//! World state snapshot for serialization.
//!
//! [`WorldSnapshot`] captures the full state of a [`World`] in a form that
//! can be serialized with rkyv. The snapshot extracts data from `Arc<Mutex<T>>`
//! and `Arc<RwLock<T>>` wrappers into owned values.
//!
//! # Layers
//!
//! There are two public layers:
//!
//! 1. **In-memory snapshot** via [`World::snapshot`] /
//!    [`World::from_snapshot`] — produces a plain [`WorldSnapshot`] value.
//!    Useful when the caller only needs round-tripping within the process
//!    (e.g. `state_hash`, client sync, test fixtures).
//! 2. **Versioned save blob** via [`World::to_save_bytes`] /
//!    [`World::from_save_bytes`] — wraps the snapshot in a header + gzip
//!    encoding so callers can persist it, stream it, or checksum it. This
//!    layer does not touch the filesystem; it emits and consumes
//!    `Vec<u8>` / `&[u8]` blobs and leaves durability concerns (atomic
//!    writes, `fsync`, file naming, cloud upload, …) to the caller.
//!
//! # Usage
//!
//! ```ignore
//! // In-memory round-trip
//! let snapshot = world.snapshot();
//! let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&snapshot).unwrap();
//! let snapshot: WorldSnapshot = rkyv::from_bytes::<WorldSnapshot, rkyv::rancor::Error>(&bytes).unwrap();
//! let world = World::from_snapshot(snapshot);
//!
//! // Save blob (the caller handles I/O)
//! let blob: Vec<u8> = world.to_save_bytes().unwrap();
//! std::fs::write("save.flib", &blob).unwrap();
//! let blob = std::fs::read("save.flib").unwrap();
//! let world = World::from_save_bytes(&blob).unwrap();
//! ```
//!
//! # Save blob format
//!
//! ```text
//! [0..8]   magic bytes: b"FLIBSAVE"
//! [8..12]  version: u32 little-endian (see SAVE_VERSION)
//! [12..]   gzip(rkyv_bytes(WorldSnapshot))
//! ```
//!
//! # Versioning policy
//!
//! Save blobs are versioned via [`SAVE_VERSION`]. Any change to the layout
//! of a serialized type (including transitively reachable types like
//! `Segment`) breaks the archived format. Per the project's "breaking
//! changes are acceptable" policy, we do not implement a migration layer:
//! bump [`SAVE_VERSION`] on any breaking change, and [`World::from_save_bytes`]
//! returns [`SaveError::VersionMismatch`] on mismatched blobs.
//!
//! # Thread pool
//!
//! The worker thread pool is not persisted. [`World::from_snapshot`] and
//! [`World::from_save_bytes`] produce a sequential (single-worker) `World`;
//! call [`World::set_thread_count`] afterwards to restore parallelism.

use crate::drone::DroneNetwork;
use crate::drone::config::TransportCostConfigRegistry;
use crate::logistics::{SlotLimitConfigRegistry, StackSizeConfig};
use crate::power::{PowerCycle, PowerNetwork, PowerNodeGraph};
use crate::utils::dense_map::DenseMap;
use crate::utils::packed_bitmap::PackedBitmap;
use factory_types::{
    ActivePowerBufferId, CyclicGeneratorId, DroneNetworkId, EnergyBufferId, PassiveConsumerId,
    PassiveGeneratorId, PowerNetworkId, PowerNodeId, ResearchTypeId, SegmentId, Ticks,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use std::fmt;

use super::power_api::{
    ActivePowerBufferArrays, CyclicGeneratorArrays, EnergyBufferArrays, PassiveConsumerArrays,
    PassiveGeneratorArrays,
};
use super::segment::Segment;

/// A serializable snapshot of the entire World state.
///
/// All `Arc<Mutex<T>>` / `Arc<RwLock<T>>` wrappers are flattened to owned values.
/// After deserialization, call [`World::from_snapshot`] to reconstruct the
/// `World` with fresh `Arc` wrappers and rebuilt derived state.
#[derive(Clone, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct WorldSnapshot {
    /// All segments with their IDs.
    pub segments: Vec<(SegmentId, Segment)>,

    /// All power networks with their IDs.
    pub power_networks: Vec<(PowerNetworkId, PowerNetwork)>,

    /// Power node graph (topology + entity attachments).
    pub power_node_graph: PowerNodeGraph,

    /// Energy buffer SoA arrays.
    pub(crate) energy_buffer_arrays: EnergyBufferArrays,
    /// Reverse index: buffers attached to each power node.
    pub(crate) node_buffers: DenseMap<PowerNodeId, Vec<EnergyBufferId>>,

    /// Passive consumer SoA arrays.
    pub(crate) passive_consumer_arrays: PassiveConsumerArrays,
    pub(crate) node_passive_consumers: DenseMap<PowerNodeId, Vec<PassiveConsumerId>>,

    /// Active power buffer SoA arrays.
    pub(crate) active_power_buffer_arrays: ActivePowerBufferArrays,
    pub(crate) node_active_buffers: DenseMap<PowerNodeId, Vec<ActivePowerBufferId>>,

    /// Passive generator SoA arrays (always-on power supply).
    pub(crate) passive_generator_arrays: PassiveGeneratorArrays,
    pub(crate) node_passive_generators: DenseMap<PowerNodeId, Vec<PassiveGeneratorId>>,

    /// Cyclic generator SoA arrays (solar, wind, etc.).
    pub(crate) cyclic_generator_arrays: CyclicGeneratorArrays,
    pub(crate) node_cyclic_generators: DenseMap<PowerNodeId, Vec<CyclicGeneratorId>>,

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

    /// Registered power cycles (solar, wind, etc.).
    pub power_cycles: Vec<PowerCycle>,

    /// ID generation counter.
    pub next_segment: usize,

    /// Per-slot generation sidecar for `PowerNetworkId`. Grows in
    /// lockstep with `power_networks` and is consulted only at wire
    /// ingress via `World::validate_power_network_ref` (#83 Part B).
    pub power_network_generations: Vec<u16>,

    /// Per-slot generation sidecar for `DroneNetworkId`. Grows in
    /// lockstep with `drone_networks` and is consulted only at wire
    /// ingress via `World::validate_drone_network_ref` (#83 Part B).
    pub drone_network_generations: Vec<u16>,
}

/// Save file magic bytes. ASCII "FLIBSAVE".
pub const SAVE_MAGIC: &[u8; 8] = b"FLIBSAVE";

/// Save file format version. Bump on any breaking change to any serialized type.
///
/// Version history:
/// - `1`: Initial format.
/// - `2`: `Segment.fluid_networks` switched from `HashMap` to
///   `DenseMap<FluidNetworkId, FluidNetwork>` (restoring the container type
///   used before commit c9cdaac moved fluid networks from `World` to
///   `Segment`). `FactoryArrays.network_groups_cache` switched from
///   `HashMap` to `BTreeMap` (rkyv-skipped, layout change is transparent).
///   `SegmentDroneState.pending_requests` and `SupplierCache.entries` are
///   now serialized instead of skipped.
/// - `3`: `DenseMap` gained a `free_list: BTreeSet<usize>` field for slot
///   reuse via [`DenseMap::allocate`](crate::utils::DenseMap::allocate).
///   Serialized instead of rebuilt-on-load so the archived form mirrors
///   in-memory state exactly.
/// - `4`: `Segment.next_fluid_network_id` field removed. Fluid network IDs
///   are now minted through `FluidNetAlloc` (backed by `DenseMap::allocate`),
///   so the segment-local counter is gone from the archived layout.
/// - `5`: `Segment.fluid_network_generations: Vec<u16>` added as the
///   per-slot generation sidecar for wire-ABA validation (#76). Bumps on
///   slot reuse via `FluidNetAlloc::allocate`, does not bump on remove or
///   merge. Consumed by `World::validate_fluid_network_ref`.
/// - `6`: `Segment.storages` narrowed from `Vec<Storage>` to
///   `StorageArrays` (tombstoned SoA container with per-slot
///   generation sidecar). `StorageId` narrowed from `{u16, u16}` to a
///   plain `u16`. Archived shape of `Segment` changes (#77).
/// - `7`: `ConnectionBufferId` narrowed from `{u16 index, u16 generation}`
///   to a plain `u16`. The `generations: Vec<u16>` sidecar inside
///   `ConnectionBufferArrays` is unchanged in shape but is now consulted
///   only at wire ingress via `World::validate_connection_buffer_ref`.
///   Archived `BufferRef::Buffer` payloads inside routers, factories,
///   stations, and segments shrink from 4 B to 2 B (#78).
/// - `8`: `RouterId` narrowed from `{u16 index, u16 generation}` to a
///   plain `u16`. The `generations: Vec<u16>` sidecar inside
///   `RouterArrays` is unchanged in shape but is now consulted only at
///   wire ingress via `World::validate_router_ref`. Archived
///   `GraphNode::Router` and `ConnectionTarget::Router` payloads shrink
///   from 4 B to 2 B (#79).
/// - `9`: `BeltId` narrowed from `{u16 index, u16 generation}` to a
///   plain `u16`. The `generations: Vec<u16>` sidecar inside
///   `BeltSleepArrays` is unchanged in shape but is now consulted only
///   at wire ingress via `World::validate_belt_ref`. Archived
///   `ExecutionStep::Belt`, `GraphEdge.belt`, and other `BeltId`-bearing
///   payloads shrink from 4 B to 2 B (#80).
/// - `10`: `FactoryId` narrowed from `{u16 index, u16 generation}` to a
///   plain `u16`. The `generations: Vec<u16>` sidecar inside
///   `FactoryArrays` is unchanged in shape but is now consulted only at
///   wire ingress via `World::validate_factory_ref`. Archived
///   `ExecutionStep::Node(GraphNode::Factory(_))` and every
///   `FactoryId`-bearing payload shrink from 4 B to 2 B (#81). Closes
///   the bespoke-SoA track of umbrella #72.
/// - `11`: `FluidTankId`, `PassiveFluidSourceId`, and `PowerConsumerId`
///   narrowed from `{u16 index, u16 generation}` to plain `u16`. The
///   `generations: Vec<u16>` sidecars inside `FluidTankArrays`,
///   `PassiveFluidSourceArrays`, and `StationPowerBuffers` are
///   unchanged in shape but are now consulted only at wire ingress via
///   `World::validate_fluid_tank_ref`,
///   `World::validate_passive_fluid_source_ref`, and
///   `World::validate_power_consumer_ref` respectively. Every archived
///   payload bearing one of these ids shrinks from 4 B to 2 B (#82).
/// - `12`: `EnergyBufferId`, `PassiveConsumerId`, `ActivePowerBufferId`,
///   `PassiveGeneratorId`, and `CyclicGeneratorId` narrowed from
///   `{u32 index, u32 generation}` to plain `u32`. The sidecars inside
///   `EnergyBufferArrays`, `PassiveConsumerArrays`,
///   `ActivePowerBufferArrays`, `PassiveGeneratorArrays`, and
///   `CyclicGeneratorArrays` shrink from `Vec<u32>` to `Vec<u16>` (per
///   the drift-threshold precondition) and are consulted only at wire
///   ingress via the corresponding `World::validate_*_ref` helpers.
///   Each id shrinks from 8 B to 4 B, and each sidecar slot from 4 B to
///   2 B (#83). Closes the bespoke-SoA track of umbrella #72 for
///   world-level power.
/// - `13`: `SegmentLocalStationId` renamed to `StationId` and narrowed
///   from `u32` to `u16`. `SegmentStationArrays` gains a narrow-arm
///   `impl_tombstoned_arrays!` with `is_alive`/`generations`/`free_list`/
///   `dead_count` fields; its sidecar is consulted only at wire ingress
///   via `World::validate_station_ref`. The dead world-level
///   `StationId(u32)` and `GlobalSlotId` types are removed. Archived
///   `StationRef`, `DroneFlightSchedule.origin_station`/`destination_station`,
///   and every `StationId`-bearing payload shrink by 2 B per occurrence
///   (#83 Part B).
/// - `14`: `PowerNetworkId` and `DroneNetworkId` migrate from monotonic
///   `u32` counters to `DenseMap::allocate` freelist reuse via
///   `PowerNetAlloc` / `DroneNetAlloc` allocator wrappers. `World` gains
///   `power_network_generations: Vec<u16>` and
///   `drone_network_generations: Vec<u16>` sidecars that grow in
///   lockstep with their respective DenseMaps and bump on slot reuse;
///   they are consulted only at wire ingress via
///   `World::validate_power_network_ref` /
///   `validate_drone_network_ref`. The `connect_power_nodes` merge
///   path now `remove`s the absorbed network from `power_networks`, so
///   its slot reenters the free list — before this change absorbed
///   networks leaked as dead memory on every merge. The
///   `next_power_network_id` / `next_drone_network_id` counters are
///   removed from both `World` and `WorldSnapshot` (#83 Part B).
/// - `15`: `FluidBufferArrays` is split into `FluidConsumerBufferArrays` +
///   `FluidProducerBufferArrays` bundled behind a new `FluidBuffers` wrapper
///   on `Segment`. `FluidConsumerId` / `FluidProducerId` narrow from the
///   legacy `{ index: u16, generation: u16 }` shape to plain `u16` tuple
///   structs via `define_simple_id!`. The per-slot `generations: Vec<u16>`
///   sidecars now live inside the two new tombstoned containers and are
///   consulted only at wire ingress via
///   `World::validate_fluid_consumer_ref` / `validate_fluid_producer_ref`.
///   This closes out the narrow-id migration umbrella (#72).
/// - `16`: `SlotStateArrays` (a flat base-offset SoA over all station
///   slots) is replaced by `Vec<StationSlots>`, a parallel column on
///   `SegmentStationArrays` where each live station owns its own inner
///   SoA. `SegmentStationArrays` joins the standard
///   `impl_tombstoned_arrays!` path (previously `compact = unsupported`)
///   and gains real slot reuse: `add` now consumes `free_list` with a
///   generation bump, and `compact_tail` drops trailing tombstones
///   across every parallel column. The `Mismatch` branch of
///   `validate_station_ref` becomes reachable.
/// - `17`: `RequestId` gains a `segment_generation: u16` field so that
///   in-flight drone messages targeting a tombstoned segment can't be
///   misrouted to a later allocation that reuses the same
///   `segment_index`. `DroneQueues::seed_request_id_counter` now takes
///   the full `SegmentId` instead of just the index, and every emitted
///   request carries its issuing segment's generation. The wire shape
///   of `RequestId` (and every message that embeds it) grows by 2 B.
pub const SAVE_VERSION: u32 = 17;

/// Error returned by [`World::to_save_bytes`] / [`World::from_save_bytes`].
///
/// [`World::to_save_bytes`]: super::orchestrator::World::to_save_bytes
/// [`World::from_save_bytes`]: super::orchestrator::World::from_save_bytes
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

impl fmt::Debug for WorldSnapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorldSnapshot")
            .field("segments", &self.segments.len())
            .field("power_networks", &self.power_networks.len())
            .field("drone_networks", &self.drone_networks.len())
            .field("current_tick", &self.current_tick)
            .finish()
    }
}
