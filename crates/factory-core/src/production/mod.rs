pub mod factory;

pub use factory::{
    BufferParams, BufferResizeResult, BufferSlotInfo, DisplacedFluid, DisplacedFluidSource,
    DisplacedStack, FactoryArrays, FactoryBatchClassification, FactoryBufferInfo,
    FactoryBufferPort, FactoryClassificationResult, FactoryConfig, FactoryState, FactoryStatus,
    FastForwardResult, FluidBufferResizeResult, MidCycleBatchResult, ObservedFactoryState, Recipe,
    RecipeChangeError, SetRecipeResult,
};

// Re-export TICK_NEVER from factory-types for backwards compatibility
pub use factory_types::TICK_NEVER;
