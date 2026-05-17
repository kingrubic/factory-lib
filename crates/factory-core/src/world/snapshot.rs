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
//! 2. **Versioned save blob** via [`Universe::to_save_bytes`](crate::world::Universe::to_save_bytes) /
//!    [`Universe::from_save_bytes`](crate::world::Universe::from_save_bytes) — wraps the snapshot in a header + gzip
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
//! bump [`SAVE_VERSION`] on any breaking change, and [`Universe::from_save_bytes`](crate::world::Universe::from_save_bytes)
//! returns [`SaveError::VersionMismatch`] on mismatched blobs.
//!
//! # Thread pool
//!
//! The worker thread pool is not persisted. [`Universe::from_snapshot`](crate::world::Universe::from_snapshot) and
//! [`Universe::from_save_bytes`](crate::world::Universe::from_save_bytes) produce a sequential (single-worker) `Universe`;
//! reconstruct via [`Universe::new_with_threads`](crate::world::Universe::new_with_threads)
//! or [`Universe::new_with_pool`](crate::world::Universe::new_with_pool) afterwards to
//! restore parallelism.

use crate::drone::config::TransportCostConfigRegistry;
use crate::drone::messages::DemandExpired;
use crate::drone::{DroneNetwork, SegmentSpatialState};
use crate::logistics::{SlotLimitConfigRegistry, StackSizeConfig};
use crate::power::{PowerCycle, PowerNetwork, PowerNodeGraph};
use crate::utils::dense_map::DenseMap;
use crate::utils::packed_bitmap::PackedBitmap;
use factory_spatial_types::WorldCoords;
use factory_types::{
    ActivePowerBufferId, CyclicGeneratorId, DroneNetworkId, EnergyBufferId, PassiveConsumerId,
    PassiveGeneratorId, PowerNetworkId, PowerNodeId, ResearchTypeId, SegmentId, Ticks, WorldId,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use std::collections::BTreeMap;
use std::fmt;

use super::orchestrator::ActiveFlight;
use super::power_api::{
    ActivePowerBufferArrays, CyclicGeneratorArrays, EnergyBufferArrays, PassiveConsumerArrays,
    PassiveGeneratorArrays,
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
    /// ingress via `Universe::validate_power_network_ref` (#83 Part B).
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

    /// Active power buffer SoA arrays.
    pub(crate) active_power_buffer_arrays: ActivePowerBufferArrays,
    pub(crate) node_active_buffers: BTreeMap<PowerNodeId, Vec<ActivePowerBufferId>>,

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

    /// All drone networks with their IDs.
    pub drone_networks: Vec<(DroneNetworkId, DroneNetwork)>,

    /// Current simulation tick.
    pub current_tick: Ticks,

    /// Global output stack size configuration.
    pub stack_size_config: StackSizeConfig,

    /// Slot limit configuration registry.
    pub slot_limit_registry: SlotLimitConfigRegistry,

    /// Transport cost configuration registry.
    pub transport_cost_registry: TransportCostConfigRegistry,

    /// Accumulated research points.
    pub research_accumulator: DenseMap<ResearchTypeId, u64>,

    /// Per-research-type caps.
    pub research_caps: DenseMap<ResearchTypeId, u64>,

    /// Blocked research bitmap.
    pub research_blocked_bitmap: PackedBitmap,

    /// ID generation counter.
    pub next_segment: usize,

    /// Per-slot generation sidecar for `DroneNetworkId`. Grows in
    /// lockstep with `drone_networks` and is consulted only at wire
    /// ingress via `Universe::validate_drone_network_ref` (#83 Part B).
    pub drone_network_generations: Vec<u16>,

    /// Phase 1.6 wire-propagation budget for drone-flight events.
    /// Persisted so multi-client deployments that configured a
    /// non-default value preserve it across save/load and resync.
    pub drone_apply_delay: Ticks,

    /// Phase 1.6 — pending [`DemandExpired`] applies keyed by their
    /// stamped `apply_at_tick`. Persisted because the per-segment
    /// drone-apply queue (which holds the events these cancellations
    /// need to drop) IS serialized, and re-emitting the cancellation
    /// inside the snapshot keeps the lockstep contract — both sides
    /// drop the queued events at the same tick. Empty whenever the
    /// snapshot is taken between ticks with no pending cancellations.
    pub pending_demand_expired_applies: BTreeMap<Ticks, Vec<DemandExpired>>,

    /// Per-segment scheduler-facing spatial state (`drone_queues` +
    /// `pending_requests`), relocated off core `Segment` in
    /// factory-spatial Step 5a-i (Blocker B, B1). Built in the **same
    /// world-major / ascending-`SegmentId`-within-world order** as
    /// [`Self::segments`] (`Universe::segment_ids()`), and consumed by
    /// `Universe::from_snapshot` into `Universe.segment_spatial`. The
    /// drone bytes simply moved from inside each serialized `Segment`
    /// to this sibling `Vec` — value- and order-identical; only the
    /// rkyv layout changed (SAVE 3→4). 5a-ii regroups this (plus the
    /// other drone fields) into a sibling `SpatialSnapshot`.
    pub segment_spatial: Vec<(SegmentId, SegmentSpatialState)>,
    // Note: `Universe::pending_drone_demand_expirations` is intentionally
    // NOT carried on this snapshot type. It's a single-tick transient
    // populated by mutation apply and drained at the end of every
    // `run_phase2`. `Universe::snapshot()` panics if the buffer is
    // non-empty at capture time, so by construction the snapshot view
    // would always carry an empty Vec. Skipping the field avoids the
    // wire bytes AND the latent footgun where a future code path
    // capturing mid-tick would silently round-trip a non-empty buffer
    // through the skip-serialize path.
}

/// Universe-tier boot/replace payload (Phase 2).
///
/// Shipped at welcome (Phase 2B) and on full resync (Phase 2J); covers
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
/// [`WorldSnapshotBundle`](super::orchestrator::Universe) in Phase 2I;
/// this payload only contains world *metadata*
/// (`worlds: Vec<(WorldId, WorldCoords)>`) so a resync client can mint
/// placeholder worlds before per-world bundles arrive.
///
/// # Phase 2A scope
///
/// Type + extractor + REPLACE applier only. The `assigned_worlds` and
/// `active_flights_projection` fields are caller-supplied: per-recipient
/// filtering happens at the server boundary in Phase 2B's
/// `build_universe_context_snapshot`. The bare
/// [`Universe::universe_context_snapshot`] extractor leaves
/// `assigned_worlds` empty and includes every entry from
/// `Universe::active_flights` in `active_flights_projection`. The
/// universe-mutation lifecycle fields described in
/// `.tmp/server-impl/phase-2-impl-notes.md`
/// (`pending_universe_mutations`, `universe_handle_id_mappings`) land
/// in Phase 2C alongside the [`UniverseMutationScheduled`] type — they
/// are *not* present in this version of the struct.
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
/// [`UniverseMutationScheduled`]: Self
/// [`Universe::apply_universe_context`]: super::orchestrator::Universe::apply_universe_context
/// [`Universe::universe_context_snapshot`]: super::orchestrator::Universe::universe_context_snapshot
#[derive(Clone, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct UniverseContext {
    /// Universe tick at snapshot time.
    pub current_tick: Ticks,

    /// Cursor for the client-side drone-output replay-rejection check
    /// in `ServerTick::tick`. Stamped at extraction time equal to
    /// [`Self::current_tick`]; the receiving client resets its
    /// `last_drone_apply_tick` to this value so any older buffered
    /// `ServerTick` is dropped as a replay. The server-side
    /// `Universe` does not carry a `last_drone_apply_tick` field —
    /// this is a wire convenience for the client's SimState.
    pub last_drone_apply_tick: Ticks,

    /// Global output stack-size config.
    pub stack_size_config: StackSizeConfig,
    /// Storage-tier slot-limit registry.
    pub slot_limit_registry: SlotLimitConfigRegistry,
    /// Drone-network transport-cost registry.
    pub transport_cost_registry: TransportCostConfigRegistry,

    /// Per-research-type caps. Empty entries mean "no cap configured".
    pub research_caps: DenseMap<ResearchTypeId, u64>,
    /// Blocked-research bitmap mirrored from `Universe`. Maintained
    /// authoritatively on the server (Phase 2E moves the compute out
    /// of `run_phase2` and routes it through the universe-mutation
    /// lifecycle); clients trust the wire value.
    pub research_blocked_bitmap: PackedBitmap,

    /// World metadata — `(WorldId, WorldCoords)` pairs in insertion
    /// order. Per-world simulation state is *not* here; it rides the
    /// per-world `WorldSnapshotBundle` payload (Phase 2I).
    pub worlds: Vec<(WorldId, WorldCoords)>,

    /// Universe-wide segment-ID allocator cursor. Restored so that
    /// post-resync segment creation continues without ID collision
    /// against entries the client may not have observed yet.
    pub next_segment: usize,

    /// All drone networks, ID-paired and serialized byte-for-byte.
    /// `network_config_ids` (the cached `DroneNetworkId →
    /// TransportCostConfigId` map on `Universe`) is *not* carried —
    /// [`Universe::apply_universe_context`] derives it from
    /// [`DroneNetwork::transport_cost_config_id`] the same way
    /// [`Universe::from_snapshot`] does, keeping the cache and
    /// underlying networks impossible to disagree.
    ///
    /// [`Universe::apply_universe_context`]: super::orchestrator::Universe::apply_universe_context
    /// [`Universe::from_snapshot`]: super::orchestrator::Universe::from_snapshot
    pub drone_networks: Vec<(DroneNetworkId, DroneNetwork)>,
    /// Per-slot generation sidecar for `DroneNetworkId`, paired with
    /// `drone_networks` (#83 Part B).
    pub drone_network_generations: Vec<u16>,

    /// Phase 1.6 wire-propagation budget for drone-flight events.
    /// Re-applied so multi-client deployments that bumped the default
    /// preserve it across resync. Mirrors the field on
    /// [`UniverseSnapshot`].
    pub drone_apply_delay: Ticks,
    /// Phase 1.6 — pending [`DemandExpired`] applies keyed by their
    /// stamped `apply_at_tick`. Carried in full (no per-world filter)
    /// — these are universe-scoped, and resync mid-window must
    /// preserve future-tick entries so the lockstep contract on
    /// cancellation drop-ticks is maintained.
    pub pending_demand_expired_applies: BTreeMap<Ticks, Vec<DemandExpired>>,
    // Note: `Universe::pending_drone_demand_expirations` is intentionally
    // NOT carried on this wire payload. See the same-named note on
    // [`UniverseSnapshot`] for the rationale.
    /// Authoritative subscription set for the recipient client (codex
    /// C9). The client overwrites its local mirror on apply, closing
    /// the "subscribe ack arrives during AwaitingResync" race. Filled
    /// per-recipient by Phase 2B's `build_universe_context_snapshot`;
    /// left empty by the bare extractor on [`Universe`].
    ///
    /// [`Universe`]: super::orchestrator::Universe
    pub assigned_worlds: Vec<WorldId>,

    /// Render-only projection of in-flight drones (codex C3). Phase 2B
    /// filters per-client to flights where `src.world` or `dst.world`
    /// lies in the recipient's [`Self::assigned_worlds`]; the bare
    /// extractor populates this with every entry from
    /// `Universe::active_flights` (the parent registry is otherwise
    /// never serialized — see its rustdoc).
    pub active_flights_projection: Vec<ActiveFlight>,
}

impl fmt::Debug for UniverseContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UniverseContext")
            .field("current_tick", &self.current_tick)
            .field("worlds", &self.worlds.len())
            .field("drone_networks", &self.drone_networks.len())
            .field("assigned_worlds", &self.assigned_worlds.len())
            .field(
                "active_flights_projection",
                &self.active_flights_projection.len(),
            )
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
/// - `1`: factory-spatial Step 1 — `SegmentDroneState`'s per-segment
///   apply queue changed from `BTreeMap<Ticks, Vec<(DroneEventKind,
///   FlightInfo)>>` to the generic `BTreeMap<Ticks,
///   Vec<EnqueuedEffect>>` (drone-agnostic `CoreEffect` + correlation +
///   kind tag; no inlined `FlightInfo`). rkyv layout change only —
///   simulation behavior is byte-identical (wake_traj unchanged).
/// - `2`: factory-spatial Step 3 — station-slot re-typed to a generic
///   `PortId { station, slot }` newtype: `NodeId::StationSlot(StationId,
///   StationSlotId)` / `GraphNode::StationSlot(..)` → `::Port(PortId)`
///   and `CorePort { segment, station, slot }` → `{ segment, port:
///   PortId }`. rkyv layout change only (save format + `EnqueuedEffect`
///   shape) — simulation behavior is byte-identical (wake_traj
///   unchanged).
/// - `3`: factory-spatial Step 4a — `SegmentDroneState` split into the
///   core port endpoint `SegmentPortState` (`station_arrays` +
///   `effect_apply_queue`) and the scheduler-facing
///   `SegmentSpatialState` (`drone_queues` + `pending_requests`), both
///   sibling fields of `Segment` (`port_state` before `spatial_state`).
///   The serialized leaf order changes (`station_arrays,
///   effect_apply_queue, drone_queues, pending_requests`); pure
///   field-relocation — simulation behavior is byte-identical (wake_traj
///   unchanged).
/// - `4`: factory-spatial Step 5a-i — Blocker B (B1):
///   `SegmentSpatialState` relocated off core `Segment` into
///   `Universe.segment_spatial`. The serialized `Segment` is now
///   drone-free; a sibling `segment_spatial: Vec<(SegmentId,
///   SegmentSpatialState)>` is added to `UniverseSnapshot` (and to the
///   per-world wire `WorldSnapshotBundle`, hence PROTOCOL 24→25 too —
///   `Segment` rides `WorldSnapshotBundle.segments`). Pure storage
///   relocation, value- and order-identical — simulation behavior is
///   byte-identical (wake_traj unchanged); rkyv layout changes.
pub const SAVE_VERSION: u32 = 4;

/// Error returned by [`Universe::to_save_bytes`](crate::world::Universe::to_save_bytes) / [`Universe::from_save_bytes`](crate::world::Universe::from_save_bytes).
///
/// [`Universe::to_save_bytes`](crate::world::Universe::to_save_bytes): super::orchestrator::Universe::to_save_bytes
/// [`Universe::from_save_bytes`](crate::world::Universe::from_save_bytes): super::orchestrator::Universe::from_save_bytes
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
            .field("drone_networks", &self.drone_networks.len())
            .field("current_tick", &self.current_tick)
            .finish()
    }
}
