//! World state snapshot for serialization.
//!
//! [`WorldSnapshot`] captures the full state of a [`World`] in a form that
//! can be serialized with rkyv. The snapshot extracts data from `Arc<Mutex<T>>`
//! and `Arc<RwLock<T>>` wrappers into owned values.
//!
//! # Usage
//!
//! ```ignore
//! // Serialize
//! let snapshot = world.snapshot();
//! let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&snapshot).unwrap();
//!
//! // Deserialize
//! let snapshot: WorldSnapshot = rkyv::from_bytes::<WorldSnapshot, rkyv::rancor::Error>(&bytes).unwrap();
//! let world = World::from_snapshot(snapshot);
//! ```

use crate::drone::DroneNetwork;
use crate::drone::config::TransportCostConfigRegistry;
use crate::fluid::{FluidNetwork, FluidNodeGraph, FluidTankArrays, PassiveFluidSourceArrays};
use crate::logistics::{SlotLimitConfigRegistry, StackSizeConfig};
use crate::power::{PowerCycle, PowerNetwork, PowerNodeGraph};
use crate::utils::dense_map::DenseMap;
use crate::utils::packed_bitmap::PackedBitmap;
use factory_types::{
    ActivePowerBufferId, CyclicGeneratorId, DroneNetworkId, EnergyBufferId, FluidNetworkId,
    PassiveConsumerId, PassiveGeneratorId, PowerNetworkId, PowerNodeId, ResearchTypeId, SegmentId,
    Ticks,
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

    /// All fluid networks with their IDs.
    pub fluid_networks: Vec<(FluidNetworkId, FluidNetwork)>,

    /// Fluid node graph (topology + entity attachments).
    pub(crate) fluid_node_graph: FluidNodeGraph,

    /// Fluid tank SoA arrays.
    pub(crate) fluid_tanks: FluidTankArrays,

    /// Fluid passive source SoA arrays.
    pub(crate) fluid_sources: PassiveFluidSourceArrays,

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

    /// ID generation counters.
    pub next_segment: usize,
    pub next_power_network_id: u32,
    pub next_fluid_network_id: u32,
    pub next_drone_network_id: u32,
}

impl fmt::Debug for WorldSnapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorldSnapshot")
            .field("segments", &self.segments.len())
            .field("power_networks", &self.power_networks.len())
            .field("fluid_networks", &self.fluid_networks.len())
            .field("drone_networks", &self.drone_networks.len())
            .field("current_tick", &self.current_tick)
            .finish()
    }
}
