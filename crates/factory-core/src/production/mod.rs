pub mod factory;

pub use factory::{
    BufferParams, DisplacedStack, FactoryArrays, FactoryBatchClassification,
    FactoryClassificationResult, FactoryConfig, FactoryState, FastForwardResult,
    MidCycleBatchResult, ObservedFactoryState, RecipeChangeError, RecipeChangeResult,
};

// Re-export TICK_NEVER from factory-types for backwards compatibility
pub use factory_types::TICK_NEVER;
