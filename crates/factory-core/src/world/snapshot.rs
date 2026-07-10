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
    ///. The SoA rows themselves ride each `Segment`'s archive.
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
pub const SAVE_VERSION: u32 = 0;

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
