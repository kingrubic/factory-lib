pub mod factory;

pub use crate::logistics::buffer::BufferSlotInfo;
pub use factory::{
    BufferParams, BufferResizeResult, DisplacedFluid, DisplacedFluidSource, DisplacedStack,
    FactoryArrays, FactoryBatchClassification, FactoryBufferInfo, FactoryBufferPort,
    FactoryClassificationResult, FactoryConfig, FactoryState, FactoryStatus, FastForwardResult,
    FluidBufferResizeResult, MidCycleBatchResult, ObservedFactoryState, Recipe, RecipeChangeError,
    SetRecipeResult,
};

// Re-export TICK_NEVER from factory-types for backwards compatibility
pub use factory_types::TICK_NEVER;
