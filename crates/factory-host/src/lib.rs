//! Listen-host deployment for factory-lib.
//!
//! A [`ListenHost`] is a single process that runs both the authoritative
//! server tick path and a local rendering client against one shared `World`.
//! This replaces the old `ClientSubsystem::new_offline()` shortcut, which
//! bypassed the server code path and so silently diverged from networked play.
//!
//! Architecture:
//!
//! ```text
//! ListenHost
//! ├── client: NetworkedClient { host: SimHost, client: ClientSubsystem }
//! └── server: ServerSubsystem (bare — does not own World)
//! ```
//!
//! The `SimHost` inside `client` is the single owner of the `World`. The
//! `ServerSubsystem` sidecar borrows `&mut World` transiently through a
//! `ServerView` during `tick()`. Because both [`ListenHost::client_view`] and
//! [`ListenHost::server_view`] take `&mut self`, they cannot coexist — exactly
//! one side holds `&mut World` at any instant, enforced at compile time.
//!
//! Every successful per-segment commit produced by the server tick is routed
//! back into the client's cache layer via `ClientView::apply_commit_cache_effects`,
//! so a pure server-side mutation immediately appears in client-side caches
//! without any explicit client-side `mutate_segment` call.
//!
//! # Forwarders, not `Deref`
//!
//! `ListenHost` does NOT implement `Deref<Target = NetworkedClient>`. An
//! earlier prototype did, but that hid two footguns:
//!
//! - `ListenHost::tick` is inherent and would silently shadow
//!   `NetworkedClient::tick` for the Deref resolution of any call expecting
//!   `&mut NetworkedClient`. A future helper written as
//!   `fn helper(c: &mut NetworkedClient) { c.tick() }` would bypass the
//!   server tick path without warning.
//! - Any new `NetworkedClient` method auto-propagates through `Deref`, so
//!   listen-host would silently expose new client-direct methods that might
//!   need server routing in listen mode.
//!
//! Instead, `ListenHost` exposes explicit forwarders for the subset of
//! methods its callers actually need. Each forwarder is a conscious choice:
//! read accessors and setup-time mutators forward directly to the client
//! (these configure the shared world or read render caches); per-tick
//! gameplay mutations should go through [`ListenHost::server_view`] plus
//! `ServerInput::ClientMutation`, which routes through the server pipeline.
//! The direct-path forwarders below are documented as such where relevant.
//!
//! # Example
//!
//! ```ignore
//! use factory_host::ListenHost;
//!
//! let mut listen = ListenHost::new();
//! let segment_id = listen.add_segment(my_segment)?;
//! // Run a tick — drives the server path, routes commits into client caches,
//! // and syncs client render caches against the post-tick world.
//! let outputs = listen.tick();
//! ```

use factory_client::factory_core::fluid::{FluidConnectionMutationResult, FluidNodeError};
use factory_client::factory_core::logistics::{SlotLimitConfig, Stack};
use factory_client::factory_core::power::{
    ActivePowerBufferError, NetworkStats, PassiveGeneratorError, PowerAttachResult,
    PowerConnectionMutationResult, PowerDetachResult, PowerDisconnectionMutationResult,
    PowerNodeError,
};
use factory_client::factory_core::production::{FactoryBufferInfo, FactoryBufferPort};
use factory_client::factory_core::world::mutation::{CommitResult, MutationError, SegmentMutation};
use factory_client::factory_core::world::segment::Segment;
use factory_client::factory_core::world::{AddSegmentError, World};
use factory_client::{
    ActivePowerBufferCacheEntry, ClientInput, ClientOutput, ClientState, ClientView, EntityCache,
    LocalBeltCache, NetworkedClient,
};
use factory_protocol::mutation::{MutationOp, MutationRequest};
use factory_server::{ServerSubsystem, ServerView};
use factory_types::{
    ActivePowerBufferId, CompactEnergy, CompactPower, FactoryId, FactoryRef, FluidNetworkRef,
    FluidNodeId, FluidNodeRef, FluidRate, FluidTankId, FluidVolume, PassiveFluidSourceId,
    PassiveGeneratorId, PowerNetworkId, PowerNodeId, PoweredEntityId, SegmentId, SlotLimitConfigId,
    StorageRef, Ticks,
};

use std::sync::{Arc, Mutex};

/// Top-level container for listen-host deployment: one process that runs both
/// the authoritative server and a local client against a single shared
/// `World`.
///
/// See the crate-level docs for the architecture, borrow-checker guarantees,
/// and the rationale for explicit forwarders (instead of `Deref`).
pub struct ListenHost {
    /// Owns the `SimHost` and the client sidecar.
    client: NetworkedClient,
    /// Bare server sidecar — does NOT own a `World`. Borrows `&mut World`
    /// transiently through a `ServerView` during `tick()`.
    server: ServerSubsystem,
}

impl ListenHost {
    /// Constructs a new `ListenHost` with the minimum apply-delay that keeps
    /// `server_view().process(ClientMutation); tick(); read(...)` synchronous.
    ///
    /// The server schedules mutations at `current + delay` and applies them
    /// inside `execute_tick` when the queue key equals `current + 1`. A delay
    /// of 1 therefore causes a mutation submitted at tick N to take effect
    /// during the very next `tick()` call — the synchronous-feel the old
    /// `ClientSubsystem::new_offline` path provided. A delay of 0 would
    /// schedule at apply_at_tick N, which `execute_tick` skips (it only
    /// drains N+1), so the mutation would never apply. Use
    /// [`with_apply_delay`](Self::with_apply_delay) for tests that want
    /// larger delays or queued-mutation behavior.
    pub fn new() -> Self {
        Self::with_apply_delay(Box::new(|_| 1))
    }

    /// Constructs a new `ListenHost` with a caller-supplied apply-delay
    /// function. The closure is called for every incoming [`MutationRequest`]
    /// and returns the number of ticks to delay before applying it.
    pub fn with_apply_delay(apply_delay_fn: Box<dyn Fn(&MutationRequest) -> Ticks>) -> Self {
        Self {
            client: NetworkedClient::new_standalone(),
            server: ServerSubsystem::new_bare(apply_delay_fn),
        }
    }

    // -----------------------------------------------------------------------
    // Component accessors (for callers that need to reach through to the
    // underlying sidecars or the shared World).
    // -----------------------------------------------------------------------

    /// Returns a reference to the embedded [`NetworkedClient`].
    pub fn client(&self) -> &NetworkedClient {
        &self.client
    }

    /// Returns a mutable reference to the embedded [`NetworkedClient`].
    pub fn client_mut(&mut self) -> &mut NetworkedClient {
        &mut self.client
    }

    /// Returns a reference to the bare server sidecar.
    pub fn server(&self) -> &ServerSubsystem {
        &self.server
    }

    /// Returns a mutable reference to the bare server sidecar.
    pub fn server_mut(&mut self) -> &mut ServerSubsystem {
        &mut self.server
    }

    /// Returns a reference to the underlying `World`.
    pub fn world(&self) -> &World {
        self.client.world()
    }

    /// Returns a transient `ClientView` bundling `&mut World` with the client
    /// sidecar. Cannot coexist with [`server_view`](Self::server_view) because
    /// both take `&mut self`.
    pub fn client_view(&mut self) -> ClientView<'_> {
        self.client.view_mut()
    }

    /// Returns a transient `ServerView` bundling `&mut World` with the server
    /// sidecar. Cannot coexist with [`client_view`](Self::client_view) because
    /// both take `&mut self`.
    pub fn server_view(&mut self) -> ServerView<'_> {
        ServerView::new(self.client.host_mut().world_mut(), &mut self.server)
    }

    // -----------------------------------------------------------------------
    // Tick
    // -----------------------------------------------------------------------

    /// Advances the simulation by one tick, driving the authoritative server
    /// tick path and routing every resulting commit into the client cache
    /// layer.
    ///
    /// Sequence:
    /// 1. **Auto-ack all registered clients.** Listen-host has no real
    ///    network peers, so any `ClientHandle` registered via
    ///    `ServerInput::AssignClient` (test stubs typically register
    ///    `ClientHandle(1)`) will never send a real `ClientTickAck`. Without
    ///    this step, the server's drift detector would progressively mark
    ///    every registered client as `Drifting` → `NeedsResync` →
    ///    `DisconnectClient` over the course of ~600 ticks and silently
    ///    drop the client from the registry. We pre-ack every registered
    ///    client at the current tick so drift stays zero.
    /// 2. **Run the server tick.** `ServerView::force_tick` executes the
    ///    authoritative tick with a `cache_sink` closure that captures
    ///    owned `CommitResult` clones into a local buffer. The sink cannot
    ///    touch `&mut World` while the server holds it, hence the buffer.
    /// 3. **Drain commits into the client cache layer.** After `force_tick`
    ///    returns the `&mut World` borrow is released, so we can take a new
    ///    `ClientView` and feed each buffered commit to
    ///    `ClientView::apply_commit_cache_effects` (which prunes caches and
    ///    re-syncs fluid-buffer caches against post-tick world state).
    /// 4. **Refresh render caches** via `ClientView::post_tick_sync`. No
    ///    local `World::run` — the server already ran it in step 2.
    ///
    /// Returns the client outputs (`TickCompleted`, etc.). Server outputs
    /// (`SendTick`, `SendWorldSnapshot`, `DisconnectClient`, …) are
    /// intentionally dropped because listen-host has no network peers.
    /// Callers that need them should use
    /// [`server_view`](Self::server_view) and call `force_tick` directly.
    pub fn tick(&mut self) -> Vec<ClientOutput> {
        // Step 1: auto-ack every registered client so drift stays at zero.
        {
            let current = self.client.world().current_tick();
            let handles: Vec<_> = self.server.clients().collect();
            for handle in handles {
                self.server.ack_client_for_listen_host(handle, current);
            }
        }

        // Step 2: run the server tick with a capturing sink.
        let mut buffered: Vec<(SegmentId, CommitResult)> = Vec::new();
        {
            let mut view = ServerView::new(self.client.host_mut().world_mut(), &mut self.server);
            let _server_out = view.force_tick(&mut |segment_id, commit| {
                buffered.push((segment_id, commit.clone()));
            });
        }

        // Step 3: drain captured commits into the client cache layer.
        {
            let mut view = self.client.view_mut();
            for (segment_id, commit) in buffered.drain(..) {
                view.apply_commit_cache_effects(segment_id, &commit);
            }
        }

        // Step 4: refresh render caches against the post-tick world.
        self.client.view_mut().post_tick_sync()
    }

    // -----------------------------------------------------------------------
    // Forwarders to NetworkedClient
    //
    // These are explicit per-method forwarders (not Deref). Each one is a
    // direct client-side path — appropriate for reads, render-cache setup,
    // and one-shot world setup. For per-tick gameplay mutations use
    // `server_view().process(ServerInput::ClientMutation { ... })` instead,
    // which routes through the authoritative server pipeline.
    // -----------------------------------------------------------------------

    /// Returns the current client state.
    pub fn state(&self) -> ClientState {
        self.client.state()
    }

    /// Returns the current simulation tick.
    pub fn current_tick(&self) -> Ticks {
        self.client.current_tick()
    }

    /// Processes a [`ClientInput`] event directly on the embedded client.
    pub fn process(&mut self, input: ClientInput) -> Vec<ClientOutput> {
        self.client.process(input)
    }

    /// Returns a reference to the client services (render caches).
    pub fn services(&self) -> &factory_client::ClientServices {
        self.client.services()
    }

    /// Returns a mutable reference to the client services (render caches).
    pub fn services_mut(&mut self) -> &mut factory_client::ClientServices {
        self.client.services_mut()
    }

    /// Returns the render cache for a segment's belts.
    pub fn belt_cache_mut(&mut self, segment: SegmentId) -> Option<&mut LocalBeltCache> {
        self.client.belt_cache_mut(segment)
    }

    /// Returns the factory cache for a segment.
    pub fn factory_cache(
        &self,
        segment: SegmentId,
    ) -> Option<&EntityCache<FactoryId, factory_client::FactoryCacheEntry>> {
        self.client.factory_cache(segment)
    }

    /// Adds a factory to the observation set for a segment.
    pub fn observe_factory(&mut self, segment: SegmentId, id: FactoryId) {
        self.client.observe_factory(segment, id)
    }

    /// Replaces the observed factory set for a segment.
    pub fn set_observed_factories(&mut self, segment: SegmentId, ids: &[FactoryId]) {
        self.client.set_observed_factories(segment, ids)
    }

    /// Submits a mutation request on the client transport side, returning the
    /// request id and the outbound `SendMutationRequest` output. This does
    /// NOT apply anything locally; it is the networked-mode code path.
    pub fn request_mutation(
        &mut self,
        segment_id: SegmentId,
        operations: Vec<MutationOp>,
        metadata: Vec<Option<Vec<u8>>>,
    ) -> (u64, Vec<ClientOutput>) {
        self.client
            .request_mutation(segment_id, operations, metadata)
    }

    /// Returns the number of pending client-side mutation requests.
    pub fn pending_mutation_count(&self) -> usize {
        self.client.pending_mutation_count()
    }

    /// Returns the number of client-side scheduled (but not yet applied)
    /// mutations.
    pub fn scheduled_mutation_count(&self) -> usize {
        self.client.scheduled_mutation_count()
    }

    // --- Direct world-setup mutators -----------------------------------------
    //
    // These forward straight to `NetworkedClient`, which mutates the shared
    // `World` directly. They are the right path for test and one-shot
    // setup (the segment/network doesn't exist yet, so there's no client
    // ownership to gate gameplay mutations on). Gameplay mutations should
    // go through `server_view().process(ClientMutation { ... })` instead.

    /// Adds a segment with an auto-generated id.
    pub fn add_segment(&mut self, segment: Segment) -> Result<SegmentId, AddSegmentError> {
        self.client.add_segment(segment)
    }

    /// Inserts a segment with a caller-chosen id.
    pub fn insert_segment(
        &mut self,
        id: SegmentId,
        segment: Segment,
    ) -> Result<(), AddSegmentError> {
        self.client.insert_segment(id, segment)
    }

    /// Mutates a segment via a closure. Direct client-side path; see the
    /// module docs — prefer `server_view().process(ClientMutation { .. })`
    /// for gameplay mutations.
    pub fn mutate_segment<F>(
        &mut self,
        segment_id: SegmentId,
        f: F,
    ) -> Option<Result<CommitResult, MutationError>>
    where
        F: FnOnce(&mut SegmentMutation<'_>),
    {
        self.client.mutate_segment(segment_id, f)
    }

    /// Returns an Arc handle to a segment for locking.
    pub fn segment(&self, id: SegmentId) -> Option<Arc<Mutex<Segment>>> {
        self.client.segment(id)
    }

    /// Registers a new slot-limit config.
    pub fn add_slot_limit_config(&mut self, config: SlotLimitConfig) -> SlotLimitConfigId {
        self.client.add_slot_limit_config(config)
    }

    // --- Power -------------------------------------------------------------

    /// Creates a new (empty) power node.
    pub fn add_power_node(&mut self) -> PowerNodeId {
        self.client.add_power_node()
    }

    /// Creates a new passive generator with the given output rate.
    pub fn add_passive_generator(&mut self, output_per_tick: CompactPower) -> PassiveGeneratorId {
        self.client.add_passive_generator(output_per_tick)
    }

    /// Removes a passive generator, returning its previous output.
    pub fn remove_passive_generator(
        &mut self,
        id: PassiveGeneratorId,
    ) -> Result<CompactPower, PassiveGeneratorError> {
        self.client.remove_passive_generator(id)
    }

    /// Attaches a passive generator to a power node.
    pub fn attach_passive_generator(
        &mut self,
        id: PassiveGeneratorId,
        node: PowerNodeId,
    ) -> Result<(), PowerNodeError> {
        self.client.attach_passive_generator(id, node)
    }

    /// Attaches a powered entity to a node.
    pub fn attach_to_power_node(
        &mut self,
        entity: PoweredEntityId,
        node: PowerNodeId,
    ) -> Result<PowerAttachResult, PowerNodeError> {
        self.client.attach_to_power_node(entity, node)
    }

    /// Detaches a powered entity from its power node.
    pub fn detach_from_power(
        &mut self,
        entity: PoweredEntityId,
    ) -> Result<PowerDetachResult, PowerNodeError> {
        self.client.detach_from_power(entity)
    }

    /// Connects two power nodes into the same network.
    pub fn connect_power_nodes(
        &mut self,
        a: PowerNodeId,
        b: PowerNodeId,
    ) -> Result<PowerConnectionMutationResult, PowerNodeError> {
        self.client.connect_power_nodes(a, b)
    }

    /// Disconnects two power nodes.
    pub fn disconnect_power_nodes(
        &mut self,
        a: PowerNodeId,
        b: PowerNodeId,
    ) -> Result<PowerDisconnectionMutationResult, PowerNodeError> {
        self.client.disconnect_power_nodes(a, b)
    }

    /// Creates a new active power buffer.
    pub fn add_active_power_buffer(
        &mut self,
        capacity: CompactEnergy,
        charge_rate: CompactPower,
    ) -> ActivePowerBufferId {
        self.client.add_active_power_buffer(capacity, charge_rate)
    }

    /// Removes an active power buffer.
    pub fn remove_active_power_buffer(
        &mut self,
        id: ActivePowerBufferId,
    ) -> Result<CompactEnergy, ActivePowerBufferError> {
        self.client.remove_active_power_buffer(id)
    }

    /// Attaches an active power buffer to a power node.
    pub fn attach_active_power_buffer(
        &mut self,
        id: ActivePowerBufferId,
        node: PowerNodeId,
    ) -> Result<(), PowerNodeError> {
        self.client.attach_active_power_buffer(id, node)
    }

    /// Drains energy from an active power buffer.
    pub fn drain_active_power_buffer(
        &mut self,
        id: ActivePowerBufferId,
        amount: CompactEnergy,
    ) -> Result<(), ActivePowerBufferError> {
        self.client.drain_active_power_buffer(id, amount)
    }

    /// Observation set for active power buffers.
    pub fn active_power_buffer_cache(
        &self,
    ) -> &EntityCache<ActivePowerBufferId, ActivePowerBufferCacheEntry> {
        self.client.active_power_buffer_cache()
    }

    /// Replaces the observed active power buffer set.
    pub fn set_observed_active_power_buffers(&mut self, ids: &[ActivePowerBufferId]) {
        self.client.set_observed_active_power_buffers(ids)
    }

    /// Adds a single active power buffer to the observation set.
    pub fn observe_active_power_buffer(&mut self, id: ActivePowerBufferId) {
        self.client.observe_active_power_buffer(id)
    }

    /// Returns the current satisfaction ratio for a power network.
    pub fn power_satisfaction(&self, network_id: PowerNetworkId) -> u64 {
        self.client.power_satisfaction(network_id)
    }

    /// Returns network stats for the network containing `node_id`.
    pub fn power_node_stats(&self, node_id: PowerNodeId) -> Option<NetworkStats> {
        self.client.power_node_stats(node_id)
    }

    /// Returns the network id a power node is part of.
    pub fn network_for_node(&self, node: PowerNodeId) -> Option<PowerNetworkId> {
        self.client.network_for_node(node)
    }

    // --- Fluids ------------------------------------------------------------

    /// Creates a new fluid node in a segment.
    pub fn add_fluid_node(
        &mut self,
        segment_id: SegmentId,
    ) -> Result<(FluidNodeRef, FluidNetworkRef), FluidNodeError> {
        self.client.add_fluid_node(segment_id)
    }

    /// Connects two fluid nodes.
    pub fn connect_fluid_nodes(
        &mut self,
        a: FluidNodeRef,
        b: FluidNodeRef,
    ) -> Result<FluidConnectionMutationResult, FluidNodeError> {
        self.client.connect_fluid_nodes(a, b)
    }

    /// Adds a tank to a fluid node.
    pub fn add_tank(
        &mut self,
        node: FluidNodeRef,
        capacity: FluidVolume,
    ) -> Result<FluidTankId, FluidNodeError> {
        self.client.add_tank(node, capacity)
    }

    /// Creates a new passive fluid source.
    pub fn add_passive_fluid_source(
        &mut self,
        segment_id: SegmentId,
        rate: FluidRate,
    ) -> Result<PassiveFluidSourceId, FluidNodeError> {
        self.client.add_passive_fluid_source(segment_id, rate)
    }

    /// Attaches a passive fluid source to a node.
    pub fn attach_passive_fluid_source(
        &mut self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
        node: FluidNodeId,
    ) -> Result<(), FluidNodeError> {
        self.client
            .attach_passive_fluid_source(segment_id, source_id, node)
    }

    /// Connects a factory fluid input to a junction.
    pub fn connect_fluid_input(
        &mut self,
        factory: FactoryRef,
        input_index: usize,
        junction: FluidNodeRef,
    ) -> Result<FluidConnectionMutationResult, FluidNodeError> {
        self.client
            .connect_fluid_input(factory, input_index, junction)
    }

    // --- Storage & factory buffer reads ------------------------------------

    /// Returns the number of alive storages in a segment.
    pub fn storage_count(&self, segment: SegmentId) -> Option<usize> {
        self.client.storage_count(segment)
    }

    /// Returns the total item count in a storage.
    pub fn storage_item_count(&self, storage: StorageRef) -> Option<u32> {
        self.client.storage_item_count(storage)
    }

    /// Returns connection buffer info for a factory.
    pub fn factory_buffer_info(&self, factory: FactoryRef) -> Option<FactoryBufferInfo> {
        self.client.factory_buffer_info(factory)
    }

    /// Returns (input_count, output_count) for a factory's buffers.
    pub fn factory_buffer_port_count(&self, factory: FactoryRef) -> Option<(usize, usize)> {
        self.client.factory_buffer_port_count(factory)
    }

    /// Pushes a stack into a factory's connection buffer.
    pub fn factory_buffer_push(
        &mut self,
        factory: FactoryRef,
        port: FactoryBufferPort,
        stack: Stack,
    ) -> Result<u16, factory_client::SegmentEntityError> {
        self.client.factory_buffer_push(factory, port, stack)
    }

    /// Pulls up to `count` items from a factory's connection buffer.
    pub fn factory_buffer_pull(
        &mut self,
        factory: FactoryRef,
        port: FactoryBufferPort,
        count: u16,
    ) -> Result<Option<Stack>, factory_client::SegmentEntityError> {
        self.client.factory_buffer_pull(factory, port, count)
    }

    /// Returns info about a single slot of a factory's connection buffer.
    pub fn factory_buffer_slot_info(
        &self,
        factory: FactoryRef,
        port: FactoryBufferPort,
    ) -> Option<factory_client::BufferSlotInfo> {
        self.client.factory_buffer_slot_info(factory, port)
    }

    /// Returns full stats for a power network.
    pub fn network_stats(&self, network_id: PowerNetworkId) -> Option<NetworkStats> {
        self.client.network_stats(network_id)
    }
}

impl Default for ListenHost {
    fn default() -> Self {
        Self::new()
    }
}
