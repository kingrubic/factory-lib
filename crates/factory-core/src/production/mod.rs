pub mod factory;

pub use factory::{
    FactoryArrays, FactoryBatchClassification, FactoryClassificationResult, FactoryConfig,
    FactoryState, FastForwardResult, MidCycleBatchResult, ObservedFactoryState, TICK_NEVER,
};

// Re-export ID types from factory-types for convenience
pub use factory_types::FactoryId;
