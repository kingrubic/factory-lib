//! Universe state snapshot for serialization.
//!
//! [`UniverseSnapshot`] captures the full state of a [`Universe`](crate::world::Universe) in a form that
//! can be serialized with rkyv. The snapshot extracts data from `Arc<Mutex<T>>`
//! and `Arc<RwLock<T>>` wrappers into owned values.
//!
//! # Layers
//!
//! There are two public layers:
//!
//! 1. **In-memory snapshot** via [`Universe::snapshot`](crate::world::Universe::snapshot) /
//!    [`Universe::from_snapshot`](crate::world::Universe::from_snapshot) — produces a plain [`UniverseSnapshot`] value.
//!    Useful when the caller only needs round-tripping within the process
//!    (e.g. `state_hash`, client sync, test fixtures).
//! 2. **Versioned save blob** via `SpatialSim::to_save_bytes` /
//!    `SpatialSim::from_save_bytes` (the combined core⊕spatial save
//!    blob lives on the driver crate) — wraps the snapshot in a
//!    header + gzip
//!    encoding so callers can persist it, stream it, or checksum it. This
//!    layer does not touch the filesystem; it emits and consumes
//!    `Vec<u8>` / `&[u8]` blobs and leaves durability concerns (atomic
//!    writes, `fsync`, file naming, cloud upload, …) to the caller.
//!
//! # Usage
//!
//! ```ignore
//! // In-memory round-trip
//! let snapshot = universe.snapshot();
//! let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&snapshot).unwrap();
//! let snapshot: UniverseSnapshot = rkyv::from_bytes::<UniverseSnapshot, rkyv::rancor::Error>(&bytes).unwrap();
//! let universe = Universe::from_snapshot(snapshot);
//!
//! // Save blob (the caller handles I/O)
//! let blob: Vec<u8> = universe.to_save_bytes().unwrap();
//! std::fs::write("save.flib", &blob).unwrap();
//! let blob = std::fs::read("save.flib").unwrap();
//! let universe = Universe::from_save_bytes(&blob).unwrap();
//! ```
//!
//! # Save blob format
//!
//! ```text
//! [0..8]   magic bytes: b"FLIBSAVE"
//! [8..12]  version: u32 little-endian (see SAVE_VERSION)
//! [12..]   gzip(rkyv_bytes(UniverseSnapshot))
//! ```
//!
//! # Versioning policy
//!
//! Save blobs are versioned via [`SAVE_VERSION`]. Any change to the layout
//! of a serialized type (including transitively reachable types like
//! `Segment`) breaks the archived format. Per the project's "breaking
//! changes are acceptable" policy, we do not implement a migration layer:
//! bump [`SAVE_VERSION`] on any breaking change, and `SpatialSim::from_save_bytes`
//! returns [`SaveError::VersionMismatch`] on mismatched blobs.
//!
//! # Thread pool
//!
//! The worker thread pool is not persisted. [`Universe::from_snapshot`](crate::world::Universe::from_snapshot) and
//! `SpatialSim::from_save_bytes` produce a sequential (single-worker) `Universe`;
//! reconstruct via [`Universe::new_with_threads`](crate::world::Universe::new_with_threads)
//! or [`Universe::new_with_pool`](crate::world::Universe::new_with_pool) afterwards to
//! restore parallelism.

use crate::logistics::{SlotLimitConfigRegistry, StackSizeConfig};
use crate::power::{PowerCycle, PowerNetwork, PowerNodeGraph};
use crate::utils::dense_map::DenseMap;
use crate::utils::packed_bitmap::PackedBitmap;
use factory_spatial::WorldCoords;
use factory_types::{
    CyclicGeneratorId, EnergyBufferId, PassiveConsumerId, PassiveGeneratorId, PowerBufferRef,
    PowerNetworkId, PowerNodeId, ResearchTypeId, SegmentId, Ticks, WorldId,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use std::collections::BTreeMap;
use std::fmt;

use super::power_api::{
    CyclicGeneratorArrays, EnergyBufferArrays, PassiveConsumerArrays, PassiveGeneratorArrays,
};
use super::segment::Segment;

/// Per-world serializable state. Pairs with [`UniverseSnapshot`] to capture
/// the per-world fields off the in-memory `World` struct.
///
/// `World::id` is reconstructed from the position of this snapshot in
/// `UniverseSnapshot::worlds`; `World::segment_ids_cache` is rebuilt from the
/// segments routed to this world via `UniverseSnapshot::segment_to_world`.
#[derive(Clone, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct WorldSnapshot {
    /// World position in Universe coordinate space.
    pub coords: WorldCoords,

    /// All power networks with their IDs.
    pub power_networks: Vec<(PowerNetworkId, PowerNetwork)>,

    /// Per-slot generation sidecar for `PowerNetworkId`. Grows in
    /// lockstep with `power_networks` and is consulted only at wire
    /// ingress via `Universe::validate_power_network_ref`.
    pub power_network_generations: Vec<u16>,

    /// Power node graph (topology + entity attachments).
    pub power_node_graph: PowerNodeGraph,

    /// Energy buffer SoA arrays.
    pub(crate) energy_buffer_arrays: EnergyBufferArrays,
    /// Reverse index: buffers attached to each power node.
    pub(crate) node_buffers: BTreeMap<PowerNodeId, Vec<EnergyBufferId>>,

    /// Passive consumer SoA arrays.
    pub(crate) passive_consumer_arrays: PassiveConsumerArrays,
    pub(crate) node_passive_consumers: BTreeMap<PowerNodeId, Vec<PassiveConsumerId>>,

    /// Node index for the segment-resident consumer-agnostic power buffers
    /// (GH #191). The SoA rows themselves ride each `Segment`'s archive.
    pub(crate) node_segment_power_buffers: BTreeMap<PowerNodeId, Vec<PowerBufferRef>>,

    /// Passive generator SoA arrays (always-on power supply).
    pub(crate) passive_generator_arrays: PassiveGeneratorArrays,
    pub(crate) node_passive_generators: BTreeMap<PowerNodeId, Vec<PassiveGeneratorId>>,

    /// Cyclic generator SoA arrays (solar, wind, etc.).
    pub(crate) cyclic_generator_arrays: CyclicGeneratorArrays,
    pub(crate) node_cyclic_generators: BTreeMap<PowerNodeId, Vec<CyclicGeneratorId>>,

    /// Registered power cycles (solar, wind, etc.).
    pub power_cycles: Vec<PowerCycle>,
}

/// A serializable snapshot of the entire Universe state.
///
/// All `Arc<Mutex<T>>` / `Arc<RwLock<T>>` wrappers are flattened to owned values.
/// After deserialization, call [`Universe::from_snapshot`](crate::world::Universe::from_snapshot) to reconstruct the
/// `Universe` with fresh `Arc` wrappers and rebuilt derived state.
#[derive(Clone, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct UniverseSnapshot {
    /// All worlds with their IDs, in id order.
    pub worlds: Vec<(WorldId, WorldSnapshot)>,

    /// All segments with their IDs (universe-scoped — segment IDs are unique
    /// across worlds). Use `segment_to_world` to recover ownership.
    pub segments: Vec<(SegmentId, Segment)>,

    /// Reverse index: segment id → owning world id. Persisted directly so
    /// `from_snapshot` can route each segment to the correct world without
    /// inferring it from segment ranges.
    pub segment_to_world: BTreeMap<SegmentId, WorldId>,

    /// Current simulation tick.
    pub current_tick: Ticks,

    /// Global output stack size configuration.
    pub stack_size_config: StackSizeConfig,

    /// Slot limit configuration registry.
    pub slot_limit_registry: SlotLimitConfigRegistry,

    /// Accumulated research points.
    pub research_accumulator: DenseMap<ResearchTypeId, u64>,

    /// Per-research-type caps.
    pub research_caps: DenseMap<ResearchTypeId, u64>,

    /// Blocked research bitmap.
    pub research_blocked_bitmap: PackedBitmap,

    /// ID generation counter.
    pub next_segment: usize,
    // The spatial/consumer serialized surface (network state, transport
    // config, pipeline delay, pending applies, and the per-segment
    // spatial state) lives in the sibling
    // `factory_drone::SpatialSnapshot`, paired with this snapshot in
    // the save blob + combined `state_hash` via `SaveBlob`.
}

/// Universe-tier boot/replace payload.
///
/// Shipped at welcome and on full resync; covers
/// every piece of state that is universe-scoped rather than per-world.
/// Idempotent under [`Universe::apply_universe_context`] — re-applying
/// the same context produces no observable change.
///
/// `research_accumulator` is **not** carried: it is eventually-
/// consistent advisory state (see `docs/claude/multiplayer.md`
/// §"Design rule"), so partial-subscription clients cannot keep it in
/// lockstep with the server. Embedder UI reads it via a separate
/// channel.
///
/// Per-world simulation state (segments, power networks) rides
/// [`WorldSnapshotBundle`](super::orchestrator::Universe);
/// this payload only contains world *metadata*
/// (`worlds: Vec<(WorldId, WorldCoords)>`) so a resync client can mint
/// placeholder worlds before per-world bundles arrive.
///
/// # Scope
///
/// Type + extractor ([`Universe::universe_context_snapshot`]) + REPLACE
/// applier only. Per-recipient state (the recipient's world-subscription
/// set, the flight projection) rides the spatial-side
/// `SpatialUniverseContext` sibling, stamped per client at the server
/// boundary (`factory-server`'s
/// `build_spatial_universe_context_snapshot`). The universe-mutation
/// lifecycle (`UniverseMutationScheduled`, the server's
/// `pending_universe_mutations` queue) is protocol/server state and is
/// *not* carried here.
///
/// # Crate location
///
/// Lives in `factory-core` (next to [`UniverseSnapshot`]) rather than
/// `factory-protocol` because the inherent extractor and applier
/// methods are on [`Universe`](super::orchestrator::Universe), and a
/// `factory-core → factory-protocol` dependency would cycle.
/// `factory-protocol` re-exports it so wire-format consumers can keep
/// using `factory_protocol::UniverseContext`.
///
/// [`Universe::apply_universe_context`]: super::orchestrator::Universe::apply_universe_context
/// [`Universe::universe_context_snapshot`]: super::orchestrator::Universe::universe_context_snapshot
#[derive(Clone, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct UniverseContext {
    /// Universe tick at snapshot time.
    pub current_tick: Ticks,

    /// Global output stack-size config.
    pub stack_size_config: StackSizeConfig,
    /// Storage-tier slot-limit registry.
    pub slot_limit_registry: SlotLimitConfigRegistry,

    /// Per-research-type caps. Empty entries mean "no cap configured".
    pub research_caps: DenseMap<ResearchTypeId, u64>,
    /// Blocked-research bitmap mirrored from `Universe`. Maintained
    /// authoritatively on the server via the universe-mutation
    /// lifecycle; clients trust the wire value.
    pub research_blocked_bitmap: PackedBitmap,

    /// World metadata — `(WorldId, WorldCoords)` pairs in insertion
    /// order. Per-world simulation state is *not* here; it rides the
    /// per-world `WorldSnapshotBundle` payload.
    pub worlds: Vec<(WorldId, WorldCoords)>,

    /// Universe-wide segment-ID allocator cursor. Restored so that
    /// post-resync segment creation continues without ID collision
    /// against entries the client may not have observed yet.
    pub next_segment: usize,
    // The spatial/consumer resync surface (last-apply tick, transport
    // config, network state, pipeline delay, pending applies, the
    // active-flight projection, and `assigned_worlds` — the
    // per-recipient filter key for the projection) lives in the sibling
    // `factory_drone::SpatialUniverseContext`, shipped alongside
    // this `UniverseContext` at welcome/full-resync.
}

impl fmt::Debug for UniverseContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UniverseContext")
            .field("current_tick", &self.current_tick)
            .field("worlds", &self.worlds.len())
            .field("next_segment", &self.next_segment)
            .finish()
    }
}

/// Save file magic bytes. ASCII "FLIBSAVE".
pub const SAVE_MAGIC: &[u8; 8] = b"FLIBSAVE";

/// Save file format version.
///
/// **Placeholder — pinned at `0` until there are downstream consumers of
/// save/load.** While the library has no external persistence consumers,
/// there is no value in tracking every schema change in a changelog here:
/// breaking changes are free, and any saved blob older than the current
/// build is discarded. Once a downstream consumer appears that needs to
/// read blobs written by an older build, start bumping this on every
/// breaking serialization change and reintroduce a `Version history`
/// section documenting each bump.
///
/// `Universe::from_save_bytes` still compares the embedded version to this
/// constant and returns `SaveError::VersionMismatch` on mismatch, so the
/// version field remains load-bearing for the in-process magic/version
/// check — it just doesn't need to encode historical migrations yet.
///
/// Version history:
/// - `0`: Placeholder. Reset from `17` after confirming no external
///   consumers depended on the running counter.
/// - `1`: factory-drone Step 1 — `SegmentDroneState`'s per-segment
///   apply queue changed from `BTreeMap<Ticks, Vec<(DroneEventKind,
///   FlightInfo)>>` to the generic `BTreeMap<Ticks,
///   Vec<EnqueuedEffect>>` (drone-agnostic `CoreEffect` + correlation +
///   kind tag; no inlined `FlightInfo`). rkyv layout change only —
///   simulation behavior is byte-identical (wake_traj unchanged).
/// - `2`: factory-drone Step 3 — station-slot re-typed to a generic
///   `PortId { station, slot }` newtype: `NodeId::StationSlot(StationId,
///   StationSlotId)` / `GraphNode::StationSlot(..)` → `::Port(PortId)`
///   and `CorePort { segment, station, slot }` → `{ segment, port:
///   PortId }`. rkyv layout change only (save format + `EnqueuedEffect`
///   shape) — simulation behavior is byte-identical (wake_traj
///   unchanged).
/// - `3`: factory-drone Step 4a — `SegmentDroneState` split into the
///   core port endpoint `SegmentPortState` (`station_arrays` +
///   `effect_apply_queue`) and the scheduler-facing
///   `SegmentSpatialState` (`drone_queues` + `pending_requests`), both
///   sibling fields of `Segment` (`port_state` before `spatial_state`).
///   The serialized leaf order changes (`station_arrays,
///   effect_apply_queue, drone_queues, pending_requests`); pure
///   field-relocation — simulation behavior is byte-identical (wake_traj
///   unchanged).
/// - `4`: factory-drone Step 5a-i — Blocker B (B1):
///   `SegmentSpatialState` relocated off core `Segment` into
///   `Universe.segment_spatial`. The serialized `Segment` is now
///   drone-free; a sibling `segment_spatial: Vec<(SegmentId,
///   SegmentSpatialState)>` is added to `UniverseSnapshot` (and to the
///   per-world wire `WorldSnapshotBundle`, hence PROTOCOL 24→25 too —
///   `Segment` rides `WorldSnapshotBundle.segments`). Pure storage
///   relocation, value- and order-identical — simulation behavior is
///   byte-identical (wake_traj unchanged); rkyv layout changes.
/// - `5`: factory-drone Step 5a-ii — the `Spatial*` protocol/save
///   split. The drone/spatial serialized surface
///   (`drone_networks`, `drone_network_generations`,
///   `transport_cost_registry`, `drone_pipeline_delay`,
///   `pending_demand_expired_applies`, and the 5a-i `segment_spatial`
///   sibling) regrouped out of the monolithic `UniverseSnapshot` into
///   the sibling `SpatialSnapshot` (factory-drone Step 5c-ii: in
///   the `factory-drone` crate);
///   the save blob is now
///   `SaveBlob``{ universe,
///   spatial }` and `Universe::state_hash` hashes that combined blob.
///   `UniverseContext` / `WorldSnapshotBundle` / `ServerTick`
///   correspondingly shed their drone fields into
///   `SpatialUniverseContext` / `SpatialWorldBundle` / `SpatialTick`
///   (a new sibling `factory-drone-protocol` crate exposes the wire
///   halves; PROTOCOL 25→26 too). Pure regrouping —
///   `pending_demand_expired_applies` stays `Vec<DemandExpired>` (the
///   element-type change is α / 5b). Simulation behavior is
///   byte-identical (wake_traj unchanged); rkyv layout changes.
/// - `6`: factory-drone Step 5b (P-α) — the self-contained
///   `CancelOp`. `pending_demand_expired_applies` (and the
///   `SpatialUniverseContext` / `SpatialWorldBundle` / per-tick
///   `DroneSegmentOutputs` carriers) element type changed
///   `Vec<DemandExpired>` → `Vec<CancelOp>` (`CancelOp` gained rkyv
///   derives + an `apply_at_tick` field + an
///   `Option<CancelFlightRef>` composed at emission from the
///   authoritative `FlightArrays`). `Universe::cancel` no longer reads
///   the render-only `active_flights`; the sweep is lockstep-safe at
///   every `drone_pipeline_delay`. `factory-drone-protocol`'s
///   `SPATIAL_PROTOCOL_VERSION` 1→2; `factory-protocol`'s
///   `PROTOCOL_VERSION` is **unchanged** (no `factory-protocol`
///   serialized type carries drone state post-5a). Wake behavior is
///   byte-identical at the parity gate (`drone_pipeline_delay = 1`); the
///   rkyv element type changes so `state_hash` / `state_traj`
///   re-records.
/// - `7`: factory-drone Phase 7a-i (closed-core boundary) — the
///   per-station `coordinates` / `network_ids` columns relocated out
///   of `SegmentStationArrays` to the spatial-owned
///   `factory_drone::SegmentStationSpatialIndex`. `UniverseSnapshot`
///   segments lose two SoA columns; the spatial save (`SpatialSnapshot`,
///   `SPATIAL_PROTOCOL_VERSION` 2→3) gains them. `factory-protocol`'s
///   `PROTOCOL_VERSION` is **unchanged** — `StationInfo` keeps its wire
///   shape (joined spatial-side). Simulation behavior is byte-identical
///   (wake_traj unchanged); the rkyv layout changes so `state_traj`
///   re-records.
/// - `8`: factory-drone Phase 7a-ii (closed-core boundary) — the
///   per-station `is_awake` / `wake_at_tick` SoA columns relocated out
///   of `SegmentStationArrays` to the spatial-owned
///   `factory_drone::SegmentStationSpatialIndex` (extending the
///   7a-i index). Two transitional core→spatial write-channels
///   (`CommitResult.stations_woken` for commit-time mutation-apply
///   helpers; `Segment.pending_station_wakes` `#[rkyv(with = Skip)]`
///   scratch for the per-tick `wake_slot_neighbors` +
///   `wake_station` paths) thread the writes; `SpatialSim::commit_segment_
///   batch_paired` + `SpatialSim::post_core` drain them. Both retired
///   by #106. `UniverseSnapshot` segments lose two more SoA columns;
///   the spatial save (`SpatialSnapshot`, `SPATIAL_PROTOCOL_VERSION`
///   3→4) gains them. `factory-protocol`'s `PROTOCOL_VERSION` is
///   **unchanged** — `StationInfo` carries no wake state. Wake_traj is
///   byte-identical (`wake_trace::current_tick` is set once per tick
///   and the per-tick bucket is sorted before hashing; the channel
///   drains stay within one ambient tick); `state_traj` re-records at
///   the SAVE bump.
/// - `9`: factory-drone Phase 7a-iii (closed-core boundary) — the
///   per-station drone reservoir (4 `available_*` / `in_flight_*` SoA
///   columns) AND the `StationConfig` drone-count slice
///   (`local_drones` / `global_drones`, both `DroneModeConfig`)
///   relocated out of `SegmentStationArrays`/`StationConfig` to the
///   spatial-owned `factory_drone::SegmentStationSpatialIndex`
///   (extending the 7a-ii index to 10 columns total). The
///   conservation invariant `available + in_flight == drone_count`
///   moves with the data to the spatial-side
///   `sanity_check_against_is_alive`. A transitional channel
///   `CommitResult.pending_drone_count_ops` threaded
///   `SetStationDroneCount` ops from core's apply (`apply_station_drone_count_op`
///   was a pure push — no dirty/wake; the spatial drain validated
///   and applied, and on success woke and marked dirty); **Phase 7e
///   Commit B (#108) retired the channel together with the apply
///   helper and the wire-op variant** — the wire op relocated to
///   `factory_drone_protocol::SpatialSegmentOp::SetStationDroneCount`,
///   applied directly via the pub
///   `SpatialSim::apply_station_drone_count_change` seam (no core
///   bridging). `StationSpec` gains 2 new top-level
///   fields (`local_drones` / `global_drones`); `StationConfig`
///   shrinks to substrate-only; `StationInfoCoreFields` drops 4 drone
///   count fields (joined spatial-side via `SpatialSim::station_info`).
///   `DroneModeConfig` relocates to `factory-spatial` (leaf).
///   `UniverseSnapshot` segments lose 4 reservoir SoA columns and 2
///   `StationConfig` fields; the spatial save (`SpatialSnapshot`,
///   `SPATIAL_PROTOCOL_VERSION` 4→5) gains them. `factory-protocol`'s
///   `PROTOCOL_VERSION` 26→27 — `SegmentOp::AddStation` carries the
///   widened `StationSpec`. Wake_traj is byte-identical (the
///   relocated wake — `spatial.station_index.wake(sid)` on success —
///   fires within the same ambient `wake_trace::current_tick`
///   bucket); `state_traj` re-records at the SAVE bump.
/// - `10`: factory-drone Phase 7b (closed-core boundary, #105) —
///   substrate seam agent-vocab cleanup. `CoreEffect::StationDrone`
///   (with `StationDroneDir`, `mode: TransportMode`,
///   `energy: CompactEnergy`) deleted; `CoreEffect::PortEnergyWithdraw
///   { node: CorePort, qty: CompactEnergy }` added (the substrate
///   energy debit half of the deleted variant). `EffectKind` variants
///   renamed and reduced: `Dispatch → EnergyWithdraw`, `Pickup →
///   Withdraw`, `Delivery → Deposit`, `Return` dropped (no substrate
///   side post-#105). The agent-side mutations (drone reservoir
///   decrement at dispatch_tick + reservoir increment + wake at
///   return_tick) move to a new spatial-side queue
///   `SegmentSpatialState.scheduler_apply_queue: BTreeMap<Ticks,
///   Vec<SchedulerApplyEvent>>` in `factory-drone` (the
///   `SPATIAL_PROTOCOL_VERSION 5 → 6` bump). The bundled wire
///   replication path (`WorldSnapshotBundle.segments` carries
///   `Segment` with the changed `EnqueuedEffect` shape) means
///   `factory-protocol`'s `PROTOCOL_VERSION 27 → 28` bumps in parallel.
///   wake_traj BYTE-IDENTICAL — return-tick wake fires in
///   `apply_scheduler_event(Return)` at the same ambient
///   `wake_trace::current_tick` bucket the legacy `StationDrone In`
///   apply used (`CompositionDriver::run` sets the tick; the drains run
///   in `pre_core` before any `advance_tick`).
///   `state_traj` re-records once at the bump.
/// - `11`: factory-drone GH #116 — `DroneQueues` seed fix. Pre-fix,
///   `SpatialSim::add_segment` / `insert_segment` / `seed_segment_spatial`
///   seeded `DroneQueues.segment_index/segment_generation` with the
///   pre-`set_id` `Segment::id()` placeholder, which for any
///   `Segment::new()` / `SegmentBuilder::build_for_world(...)` caller
///   was always `(0, 0)`. Multiple segments shared the seed, so their
///   first emitted `RequestId`s collided as `(0, 0, 0)`, `(0, 0, 1)`,
///   …; the network's `pending_demands: BTreeMap<RequestId, _>` (and
///   `pending_dispatches`) overwrote the duplicates with no collision
///   check, silently dropping demand requests at the losing segments
///   and stranding their `PendingRequest`s until the safety-net at
///   `DEMAND_REQUEST_TIMEOUT = 200` ticks tripped. Post-fix the seed
///   is the registered `SegmentId` returned by `core.add_segment` (or
///   the user-provided `id` for `insert_segment` /
///   `seed_segment_spatial`), so per-segment `RequestId` namespaces
///   are distinct by construction. `DroneQueues`'s archived fields
///   carry the seed (rkyv-`Archive` derive, no `Skip`), so old saves
///   contain the broken-seed values; bump rejects old saves at load
///   to avoid silently propagating the bug. `SpatialSnapshot.segment_spatial`
///   shape unchanged; only the seed values differ for multi-segment
///   `SegmentBuilder` scenarios. Parity goldens BYTE-IDENTICAL by
///   construction (all 5 scenes pass `Segment::with_id(SegmentId::new(N, 0))`
///   arguments matching `next_segment` allocation, so the pre-fix
///   construction-id seed coincided with the registered id).
///   `SPATIAL_PROTOCOL_VERSION 10 → 11` bumps in parallel
///   (`DroneQueues` rides via `SpatialSnapshot` → `SpatialWorldBundle`
///   → `SaveBlob`). `PROTOCOL_VERSION` unchanged (no core-wire shape
///   change).
/// - `12`: #118 — substrate-level energy reservation. `StationPowerBuffers`
///   gains the `reserved_energy: Vec<CompactEnergy>` SoA column, and
///   `CoreEffect` gains the `PortEnergyReserve { node, qty }` variant
///   (applied in-place at flight commit, never enqueued — `EffectKind`
///   unchanged). Both shapes ride the core save (`Segment.power_buffers`
///   directly; `Segment.port_state.effect_apply_queue` carries
///   `EnqueuedEffect → CoreEffect`'s expanded tag-space). `consume_amount`
///   becomes infallible bookkeeping; cancel-time release through
///   `release_energy_reservation` (no public API delta here, just call
///   sites). `factory_protocol::PROTOCOL_VERSION 30 → 31` bumps in
///   parallel (`Segment` rides the wire via `UniverseSnapshot.segments`
///   / `WorldSnapshotBundle.segments`). `SPATIAL_PROTOCOL_VERSION`
///   unchanged (spatial wire never carries `CoreEffect`).
/// - `13`: post-#118 review #121 footgun-1 — drone-private
///   `SchedulerEventKind::DeliveryCleanup { demander: PortId }`
///   variant. The substrate `PortDeposit` arm (now in
///   `Segment::apply_due_port_effects`, GH #157)
///   no longer touches `pending_requests`; the demander-side cleanup
///   now rides the drone-private `SegmentSpatialState.scheduler_apply_queue`
///   at delivery_tick (enqueued by `SpatialSim::enqueue_flight_events`
///   / `collect_flight_events` alongside the substrate `PortDeposit`,
///   swept in lockstep by `cancel_sweep_kinds` for `OwnerKilledOutbound`
///   / `Converted`). `SPATIAL_PROTOCOL_VERSION 11 → 12` bumps in
///   parallel (the new variant rides via `SegmentSpatialState`'s
///   `scheduler_apply_queue` archived in `SpatialSnapshot` /
///   `SpatialWorldBundle`). `factory_protocol::PROTOCOL_VERSION`
///   unchanged (spatial wire only; `CoreEffect` shape unchanged).
/// - `14`: #119 — station-slot reuse ABA defense. `CoreEffect::{PortWithdraw,
///   PortDeposit, PortEnergyWithdraw}` each gain a `station_generation: u16`
///   field captured at enqueue time. Apply / cancel-release sites validate
///   the stamp + the target slot's `is_valid` bit before mutation; a
///   mismatch (slot reused or tombstoned since enqueue) silently skips
///   so the NEW occupant's accounting / energy is not corrupted. The
///   `EnqueuedEffect` archive grows by `+2 bytes × 3 variants` (one per
///   queued substrate effect on a typical flight). `PROTOCOL_VERSION 31
///   → 32` bumps in parallel (`Segment` rides the wire via
///   `UniverseSnapshot.segments` / `WorldSnapshotBundle.segments`).
///   `SPATIAL_PROTOCOL_VERSION` unchanged (spatial wire never carries
///   `CoreEffect`; `PendingRequest` stays unstamped — the
///   `consume_structural` retain on station removal closes the
///   `pending_requests`-path ABA by construction).
/// - `15`: C1 follow-up to #119 — spatial-side `SchedulerApplyEvent` ABA
///   defense. `SchedulerEventKind::{Dispatch, Return}` each gain a
///   `station_generation: u16` field captured at flight commit from the
///   owner station's generation. `apply_scheduler_event` validates the
///   stamp before any reservoir mutation / wake; mismatch silently
///   skips (per the same gate pattern as #119's substrate apply).
///   The Converted re-queue (`SpatialSim::cancel` step 5) reuses the
///   original swept Return event VERBATIM to preserve its stamp —
///   reading the generation at cancel-apply time would defeat the gate
///   on a post-cancel owner ABA. `SchedulerEventKind` is embedded in
///   `SegmentSpatialState.scheduler_apply_queue`, which rides
///   `SpatialSnapshot.segment_spatial` over the wire (`SpatialTick`,
///   `SpatialWorldBundle`) and over the save (`SaveBlob`), so
///   `SPATIAL_PROTOCOL_VERSION 12 → 13` bumps in parallel.
///   `PROTOCOL_VERSION` unchanged (no `CoreEffect` shape change).
///   `DeliveryCleanup` stays unstamped — `consume_structural`'s retain
///   on station removal clears the demander's `pending_requests` before
///   the cleanup can fire.
/// - `16`: #149 — fluid node-ID reuse hardening. `FluidNodeGraph` gains a
///   `node_free_list` + `node_generations` sidecar (deterministic lowest-first
///   reuse + ABA defense); the graph rides the save via `Segment`, so its rkyv
///   archive shape changes. `factory_protocol::PROTOCOL_VERSION 32 → 33` bumps
///   in parallel. `SPATIAL_PROTOCOL_VERSION` unchanged (core-only change).
/// - `17`: #156 (pre-pipeline hardening) — `PendingRequest` gains a
///   `deadline: Ticks` field (flight-aware message-loss sweep: extended at
///   flight commit to delivery + `DEMAND_REQUEST_SLACK`); rides the save via
///   `SpatialSnapshot.segment_spatial`. `SPATIAL_PROTOCOL_VERSION 13 → 14`
///   bumps in parallel; `factory_protocol::PROTOCOL_VERSION` unchanged.
/// - `18`: #156 (scheduler pipeline) — `SpatialSnapshot` gains
///   `pending_scheduler_outputs: Option<NetworkOutputs>` (the
///   decided-but-not-yet-enqueued scheduler outputs; a server restored
///   from save resumes the one-tick-deep pipeline from the field), and
///   `CancelOp` gains `target_never_enqueued: bool` (suppression +
///   Converted-assert gating for cancels targeting pending-decided
///   flights). `CancelOp` rides the save via
///   `SpatialSnapshot.pending_demand_expired_applies`.
///   `SPATIAL_PROTOCOL_VERSION 14 → 15` bumps in parallel;
///   `factory_protocol::PROTOCOL_VERSION` unchanged.
/// - `19`: GH #150 review — the queued-effect representation shrinks to
///   the queueable subset: `CoreEffect` drops the never-enqueued
///   `PortReserve` / `PortEnergyReserve` variants (the reservations are
///   in-place calls — `apply_port_reserve` / `apply_port_energy_reserve`),
///   and `EnqueuedEffect` drops its stored `kind: EffectKind` (now
///   derived from the payload variant via `EnqueuedEffect::kind()`).
///   The queue rides the save via `Segment.port_state.effect_apply_queue`,
///   so the rkyv archive shape changes (enum tag set + struct width).
///   `factory_protocol::PROTOCOL_VERSION 33 → 34` bumps in parallel;
///   `SPATIAL_PROTOCOL_VERSION` unchanged (core-resident queue).
/// - `20`: GH #150 review — `NetworkOutputs` drops the three
///   `pending_*` echo fields (scheduler inputs echoed into outputs;
///   zero readers). SAVE-only: `NetworkOutputs` rides exclusively
///   `SpatialSnapshot.pending_scheduler_outputs`, and `SpatialSnapshot`
///   appears in no wire message (the resync carriers are
///   `SpatialUniverseContext` / `SpatialWorldBundle`, which don't
///   carry it) — `SPATIAL_PROTOCOL_VERSION` and
///   `factory_protocol::PROTOCOL_VERSION` both unchanged.
/// - `21`: GH #158 158-i-b — the supplier cache normalizes from a single
///   `BTreeMap<(item, station, slot), CachedCapacity>` to `SlotCapacity`
///   rows + a `StationMeta` station-scoped sidecar, each carrying its own
///   per-scope anticipation stamp (the dead TTL `cached_at` field is
///   dropped). The cache rides the save via `DroneNetwork` (spatial
///   snapshot) and `DroneQueues` (`SegmentSpatialState.segment_spatial`),
///   so the rkyv archive shape changes. `SPATIAL_PROTOCOL_VERSION 15 → 16`
///   bumps in parallel (the cache also rides the resync projection);
///   `factory_protocol::PROTOCOL_VERSION` unchanged.
/// - `22`: GH #166 — construction-static station coordinates move into a
///   per-network `DroneNetwork.station_coords` registry;
///   `StationMeta.coordinates`, `CapacityUpdate.coordinates`, and
///   `DemandRequest.demander_coords` are dropped. Rides the save via
///   `DroneNetwork` (spatial snapshot) and `DroneQueues`
///   (`SegmentSpatialState.segment_spatial`), so the archive shape
///   changes. `SPATIAL_PROTOCOL_VERSION 16 → 17` bumps in parallel;
///   `factory_protocol::PROTOCOL_VERSION` unchanged.
/// - `23`: GH #164 164-ii-a — the per-segment demand-gen supplier cache
///   (`DroneQueues.supplier_cache`) partitions by drone network from a single
///   `SupplierCache` to `BTreeMap<DroneNetworkId, SupplierCache>` (one
///   sub-cache per network with a live member station on the segment). The
///   cache rides the save via `DroneQueues`
///   (`SegmentSpatialState.segment_spatial`), so the rkyv archive shape
///   changes. `SPATIAL_PROTOCOL_VERSION 17 → 18` bumps in parallel (the cache
///   also rides the resync projection); `factory_protocol::PROTOCOL_VERSION`
///   unchanged.
/// - `24`: GH #183 (#182 P0) — save assembly moves off `SpatialSim` onto
///   the composition layer and the blob generalizes: the fixed 2-field
///   `SaveBlob { universe, spatial }` becomes
///   `factory_composition::SaveBlob { universe, addons: Vec<(AddonTag, Vec<u8>)> }`
///   (each addon's typed `AddonSave::SaveState` serialized into one tagged,
///   independently-encoded section). Spatial is the only addon, so the
///   section vector has length one — behaviour is identical, but the rkyv
///   archive shape changes (added section framing). Save-only: no wire
///   change — `SPATIAL_PROTOCOL_VERSION` and `factory_protocol::PROTOCOL_VERSION`
///   both unchanged.
/// - `25`: #187 phase 1b — `LocalCoords` drops its `z` field (the within-world
///   frame is 2-D) and the distance metric moves `f32` → deterministic
///   fixed-point. `GlobalPosition` (embedded in station/world snapshot state)
///   reshapes, so the rkyv archive changes; the fixed-point metric also
///   re-values the f32-derived trip costs. `PROTOCOL_VERSION` and
///   `SPATIAL_PROTOCOL_VERSION` bump in parallel.
/// - `26`: GH #189 G0 — construction-request (ghost) subsystem types + storage.
///   `SegmentSpatialState` gains a per-segment `GhostArrays` SoA (empty), and
///   `SpatialSim` gains a cross-segment `ConstructionSubsystem` (per-world
///   build queue + drone pool, empty). Both ride the spatial save via
///   `SpatialSnapshot` (`SegmentSpatialState.segment_spatial` + the new
///   `construction` field), so the rkyv archive shape changes.
///   `SPATIAL_PROTOCOL_VERSION 21 → 22` bumps in parallel (the state also rides
///   the resync carriers + per-world checksum); `factory_protocol::PROTOCOL_VERSION`
///   unchanged (the born-config `Add` reuses the existing `SegmentOp::Add*`
///   wire; all construction-drone capacity stays spatial-tier).
/// - `27`: GH #189 G1 — construction-ghost MVP behavior. `GhostArrays`
///   grows the born-config `spec` (`ConstructionSpec`) + `wake_at_tick`
///   columns it now actually stores, so the per-segment spatial archive
///   shape changes (the rows ride `SpatialSnapshot` via `segment_spatial`).
///   `SPATIAL_PROTOCOL_VERSION 22 → 23` bumps in parallel (the new
///   `SpatialTick.construction_events` wire channel); `factory_protocol::PROTOCOL_VERSION`
///   unchanged (born-config `Add` still rides the existing `SegmentOp::Add*`).
//
// GH #189 G3a (`ConfigureGhost` + the replicated `GhostState::Intent →
// Construction` build-start transition) does NOT bump SAVE: the `GhostState`
// rkyv layout is unchanged (both variants have existed since G1), so a save
// remains format-compatible — G3a only makes the `Construction` value newly
// *reachable* (a behavior change, not a format change). Only
// `SPATIAL_PROTOCOL_VERSION 24 → 25` bumps (the new `ConfigureGhost` wire op +
// `GhostIdRef`). G3b/G3c likewise don't bump SAVE (resync-only mappings / a
// wire-only `GhostOp` variant + spec boxing).
//
// - `28`: GH #189 G4a-i — capacity-limited construction-drone flight storage.
//   `ConstructionDronePool` reshapes `{available → total, in_flight}` (same
//   two-`u16` rkyv layout, but now seeded by the new
//   `GhostOp::SetConstructionCapacity` config op), and `ConstructionSubsystem`
//   gains a per-world `construction_flights` (`ConstructionFlightArrays` SoA,
//   empty) — both ride the spatial save via `SpatialSnapshot.construction`, so
//   the rkyv archive shape changes. `SPATIAL_PROTOCOL_VERSION 27 → 28` bumps in
//   parallel; `factory_protocol::PROTOCOL_VERSION` unchanged (capacity is
//   spatial-tier, the born-config `Add` still rides `SegmentOp::Add*`).
// - `29`: GH #189 G4a-ii — real capacity-limited construction-drone dispatch.
//   `GhostArrays` drops its `wake_at_ticks` column (the fixed G1 build timer
//   retires; the completion tick now lives on the flight), and the in-flight
//   `ConstructionFlightArrays` rows + the now-non-empty `ConstructionDronePool`
//   become reachable saved state — both reshape the per-segment / cross-segment
//   spatial archive via `SpatialSnapshot`. `SPATIAL_PROTOCOL_VERSION 28 → 29`
//   bumps in parallel (the new `ConstructionEvent::GhostDispatched` wire variant
//   + the dropped `GhostPlaced.wake_at_tick`); `factory_protocol::PROTOCOL_VERSION`
//   unchanged (40).
// - `30`: GH #189 G5a — construction build time + the `GhostState::Building`
//   state. `GhostState` gains a third variant `Building { add_apply_tick,
//   add_handle }` (the cancel-of-committed-`Add` window boundary + the
//   handle-match teardown linkage carried on the hashed row), and
//   `ConstructionSubsystem` gains a per-world `construction_build_times` map —
//   both reshape the spatial archive via `SpatialSnapshot`. `SPATIAL_PROTOCOL_VERSION
//   29 → 30` bumps in parallel (the new `GhostOp::SetConstructionBuildTime` op +
//   the `GhostCommitting.add_apply_tick` field + the `SpatialWorldBundle.
//   construction_build_time` resync field); `factory_protocol::PROTOCOL_VERSION`
//   unchanged (build time is spatial-tier).
// - `31`: GH #198 D0 — per-slot storage filters. `Storage` gains a sparse
//   `slot_filters: BTreeMap<u32, SlotFilter>` (keyed by slot index; empty =
//   all-`Any`), reshaping the core `Storage` rkyv archive carried in
//   `UniverseSnapshot`'s segment storages. `factory_protocol::PROTOCOL_VERSION
//   40 → 41` bumps in parallel (the same `Storage` archive rides the resync
//   `WorldSnapshotBundle`); `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION`
//   unchanged (no spatial payload).
// - `32`: GH #202 P0 — station-removal carry-home. `CancelFlightRef` gains a
//   `direction: FlightDirection` field (for the direction-keyed `Converted`
//   sweep), and `CancelOp`/`CancelFlightRef` are serialized in the spatial
//   addon's `SpatialSnapshot.pending_demand_expired_applies`. The
//   `factory-composition` `SaveBlob` gates **every** section (core +
//   each addon) under this single core `SAVE_VERSION` (no independent spatial
//   save version), so the saved-`CancelOp` shape change rides this bump.
//   `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION 34 → 35` bumps in
//   parallel (`CancelOp` is broadcast); `factory_protocol::PROTOCOL_VERSION`
//   unchanged (no core wire change — carry-home reuses `BouncedRedeposit`).
// - `33`: GH #203 — drone flight storage unified onto the wire's
//   owner-relative model. The spatial addon's `FlightArrays` SoA (carried
//   byte-for-byte inside `SpatialSnapshot.drone_networks`) reshapes: the
//   station arrays store the owner/far endpoints directly
//   (`owner_stations` / `far_stations`) instead of cargo-relative
//   supplier/demander (`from_stations` / `to_stations`), so a PULL row's two
//   station values swap position; `source_slots` becomes `owner_slots`; and
//   the write-only `dest_slots` array is dropped (the far slot rides only on
//   the wire). Pure storage-layout/naming change — no wire type changed, so
//   `SPATIAL_PROTOCOL_VERSION` and `factory_protocol::PROTOCOL_VERSION` both
//   stay put; `wake_traj` goldens are byte-identical (behavior-neutral),
//   only `state_traj` re-records.
// - `34`: GH #192 P1a — construction depots. The spatial addon's
//   `ConstructionSubsystem` archive (carried in `SpatialSnapshot.construction`
//   + the per-world resync bundle) reshapes: the per-world `drone_pools` map
//   becomes `depots: BTreeMap<WorldId, ConstructionDepot>` (segment + coords
//   + pool + power-buffer ref/generation), a per-world
//   `construction_transport_costs` map is added (absent ≡ default), and
//   `ConstructionFlightArrays` gains a `reserved_energy` column (the stamped
//   per-trip energy the server ledger rebuild sums on restore).
//   `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION 35 → 36` bumps in
//   parallel; `factory_protocol::PROTOCOL_VERSION` unchanged (no core
//   wire/save/behavior change — the only core touch is the pub widening of
//   `validate_active_power_buffer_ref`).
//
// - v35 (GH #192 P1b — construction materials): the spatial section
//   reshapes again — the ghost rows' spec column becomes the drone-side
//   `GhostSpec { target, materials }` (the material bill),
//   `ConstructionFlightArrays` gains the per-flight `material_lines`
//   routing column (`(correlation, slot)` per bill line), and the
//   `ConstructionDepot` row gains the `material_station` ref +
//   generation. `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION
//   36 → 37` bumps in parallel; `factory_protocol::PROTOCOL_VERSION`
//   unchanged (no core wire/save/behavior change — the only core touches
//   are comment/doc updates in `drone/station.rs`).
// - `36`: GH #191 P1a — segment-local consumer-agnostic power buffers.
//   `Segment` gains the `power_buffer_arrays: PowerBufferArrays` SoA
//   (charge/capacity/charge_rate/network_ids/energy_remainder/
//   is_charging_online + a `PowerBufferGeneration` tombstone sidecar),
//   reshaping the segment archive carried in `UniverseSnapshot`.
//   `factory_protocol::PROTOCOL_VERSION 41 → 42` bumps in parallel (the
//   new `SegmentOp::{AddPowerBuffer, RemovePowerBuffer, AttachPowerBuffer,
//   DetachPowerBuffer, DrainPowerBuffer}` family + the segment archive
//   rides the resync `WorldSnapshotBundle`);
//   `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION` unchanged (no
//   spatial payload — the drone-side cutover is P1b).
// - `37`: GH #191 P1b — drone logistics trip energy cut over to the
//   segment power buffers; the station-bound core energy machinery is
//   deleted. The segment archive reshapes twice over: `Segment` loses
//   `power_buffers: StationPowerBuffers` (the whole type is gone, with
//   `PowerConsumerId`/`PowerConsumerGeneration`/`PowerConsumerRef`),
//   `SegmentStationArrays` loses its `power_consumer_ids` column, and
//   `StationConfig` loses `energy_buffer_capacity`/`energy_charge_rate`
//   (which also reshapes the ghost `ConstructionSpec` payloads that
//   embed `StationSpec`). The spatial section reshapes in parallel:
//   `SegmentStationSpatialIndex` gains the `power_source_buffers` /
//   `power_source_generations` link columns, `FlightArrays` gains the
//   `power_sources`/`power_source_generations`/`reserved_energies`
//   commit-stamp columns, and `PendingRequest` loses `consumer_id`.
//   `factory_protocol::PROTOCOL_VERSION 42 → 43` (the `StationSpec`
//   wire reshape: `power_network_id` + the config energy fields
//   deleted) and `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION
//   37 → 38` (`FlightInfo` drain-stamp payload, `SetStationPowerSource`,
//   the `CapacityUpdate`/`DemandRequest` physical-charge semantic) bump
//   in parallel.
// - `38`: GH #191 P2a — the construction-depot power foot retargets from
//   the world-tier `ActivePowerBufferArrays` to a segment power buffer in
//   the depot's anchor segment: the spatial section's `ConstructionDepot`
//   row reshapes (`power_buffer: ActivePowerBufferId` →
//   `PowerBufferId` + `power_buffer_generation: u16` →
//   `PowerBufferGeneration`). `factory_drone_protocol::
//   SPATIAL_PROTOCOL_VERSION 38 → 39` bumps in parallel
//   (`GhostOp::PlaceConstructionDepot` carries a `PowerSourceWireRef`);
//   `factory_protocol::PROTOCOL_VERSION` unchanged (no core wire change —
//   #211 claims 44).
// - `39`: GH #191 P2b — the world-tier active-power-buffer entity family
//   retires (it had zero consumers after P2a). `WorldSnapshot` loses the
//   `active_power_buffer_arrays: ActivePowerBufferArrays` row and the
//   `node_active_buffers` node index; the types themselves are deleted.
//   `factory_protocol::PROTOCOL_VERSION 43 → 44` bumps in parallel (the
//   `PowerTopologyOp::{Add,Remove,Attach,Detach,Drain}ActivePowerBuffer`
//   wire family + `ActivePowerBufferIdRef` + `WorldIdMappings.
//   active_power_buffers` + `PowerIdKind::ActivePowerBuffer` are deleted;
//   `PowerTopologyOp` rides the resync `WorldSnapshotBundle`'s pending
//   mutations). `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION`
//   unchanged (no spatial payload). #211 now claims 45.
// - `40`: GH #212 P4 — `SlotBankSpec` folds its flat consumer fields
//   (placement + transport fleet) into a single opaque
//   `seed: factory_spatial::TransportSeed` the closed core never reads;
//   every persisted payload embedding the spec reshapes — the ghost
//   `ConstructionSpec` bills carried in the spatial save section.
//   Naming/structure only (no behavior change) — the final step of
//   #212's genericization of core's slot-bank wire vocabulary.
//   `factory_protocol::PROTOCOL_VERSION 44 → 45` (the
//   `SegmentOp::AddSlotBank` archive; #212 P4 takes 45, so #211 rebases
//   to 46) and `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION
//   39 → 40` (the spec rides the spatial wire inside `ConstructionSpec`)
//   bump in parallel.
// - `41`: GH #217 P4 — compiled mode's state persists. `Segment::compiled_state`
//   loses its `#[rkyv(with = Skip)]` (and `CompiledSegmentState` /
//   `ExternalInput` / `ExternalOutput` gain rkyv derives), so the compiled
//   `Option<CompiledSegmentState>` now occupies a fixed archived slot on
//   **every** segment (rkyv sizes an `Option` slot to its payload even when
//   `None`) — reshaping the segment archive carried in `UniverseSnapshot` and
//   the welcome/full-resync `WorldSnapshotBundle`. `factory_protocol::
//   PROTOCOL_VERSION 47 → 48` bumps in parallel (the resync bundle reuses the
//   `Segment` rkyv — sweep-complete per ruling R3, no separate re-encode);
//   `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION 40` is unchanged (no
//   spatial payload). Behavior-neutral for non-compiled segments — `wake_traj`
//   parity goldens stay byte-identical; only `state_traj` re-records (the
//   archived-layout growth touches every segment's `state_hash`).
// - `42`: GH #234 — the in-flight drone registry survives a save. The spatial
//   addon's `SpatialSnapshot` gains a flat `active_flights: Vec<ActiveFlight>`
//   field (the same `ActiveFlight` element the resync
//   `SpatialUniverseContext.active_flights_projection` already carries), so a
//   server restored mid-flight keeps its bounce-react demander lookup instead
//   of skipping the withdraw-bounce sweep and fabricating cargo. The
//   `factory-composition` `SaveBlob` gates every section under this single core
//   `SAVE_VERSION`, so the reshaped spatial section rides this bump.
//   `factory_drone_protocol::SPATIAL_PROTOCOL_VERSION 42 → 43` bumps in parallel
//   (the same `SpatialSnapshot` shape rides the composite save);
//   `factory_protocol::PROTOCOL_VERSION` unchanged (no core wire/save change).
//   Behavior- AND hash-neutral: `active_flights` is runtime-only, dropped from
//   `state_hash` via `SpatialSnapshot::into_hashable`, so BOTH `state_traj` and
//   `wake_traj` parity goldens stay byte-identical (the projection reproduces
//   the pre-#234 hash bytes).
pub const SAVE_VERSION: u32 = 42;

/// Error returned by `SpatialSim::to_save_bytes` /
/// `SpatialSim::from_save_bytes` (the combined core⊕spatial save blob
/// lives on the driver crate; this error type stays core).
#[derive(Debug)]
pub enum SaveError {
    /// Gzip encoding or decoding error. Gzip is buffered in-memory, so an
    /// `Io` error here indicates a malformed compressed payload (e.g. a
    /// truncated or corrupted save blob), not a filesystem failure — this
    /// API does not touch the filesystem.
    Io(std::io::Error),
    /// Blob does not start with [`SAVE_MAGIC`].
    BadMagic,
    /// Version field does not match [`SAVE_VERSION`].
    VersionMismatch { found: u32, expected: u32 },
    /// rkyv failed to serialize or deserialize the snapshot payload.
    Rkyv(String),
}

impl fmt::Display for SaveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SaveError::Io(e) => write!(f, "save blob gzip codec error: {}", e),
            SaveError::BadMagic => write!(f, "save blob has bad magic (not a factory-lib save)"),
            SaveError::VersionMismatch { found, expected } => write!(
                f,
                "save blob version mismatch: found {}, expected {}",
                found, expected
            ),
            SaveError::Rkyv(msg) => write!(f, "save blob rkyv error: {}", msg),
        }
    }
}

impl std::error::Error for SaveError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            SaveError::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<std::io::Error> for SaveError {
    fn from(e: std::io::Error) -> Self {
        SaveError::Io(e)
    }
}

impl fmt::Debug for UniverseSnapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let total_power_networks: usize = self
            .worlds
            .iter()
            .map(|(_, w)| w.power_networks.len())
            .sum();
        f.debug_struct("UniverseSnapshot")
            .field("worlds", &self.worlds.len())
            .field("segments", &self.segments.len())
            .field("power_networks", &total_power_networks)
            .field("current_tick", &self.current_tick)
            .finish()
    }
}
