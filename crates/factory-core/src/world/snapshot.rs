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

use crate::drone::DroneNetwork;
use crate::drone::config::TransportCostConfigRegistry;
use crate::drone::messages::DemandExpired;
use crate::logistics::{SlotLimitConfigRegistry, StackSizeConfig};
use crate::power::{PowerCycle, PowerNetwork, PowerNodeGraph};
use crate::utils::dense_map::DenseMap;
use crate::utils::packed_bitmap::PackedBitmap;
use factory_types::{
    ActivePowerBufferId, CyclicGeneratorId, DroneNetworkId, EnergyBufferId, PassiveConsumerId,
    PassiveGeneratorId, PowerNetworkId, PowerNodeId, ResearchTypeId, SegmentId, Ticks, WorldCoords,
    WorldId,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use std::collections::BTreeMap;
use std::fmt;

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

    /// Phase 1.6 — mutation-driven cleanup buffer for
    /// [`DemandExpired`] entries that haven't yet been merged into
    /// `NetworkOutputs.demand_expirations` (drained at the end of
    /// every `run_phase2`). Typically empty between ticks, but
    /// persisted defensively so any mid-run station-removal cleanup
    /// state survives a snapshot taken inside a paused embedder.
    pub pending_drone_demand_expirations: Vec<DemandExpired>,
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
pub const SAVE_VERSION: u32 = 0;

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
