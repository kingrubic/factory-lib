//! Core logistics primitives and data structures for moving item stacks.

pub mod belt;
pub mod buffer;
pub mod router;
pub mod stack;
pub mod storage;

// Re-export the main types for easier access
pub use belt::{
    Belt, BeltAdvanceResult, BeltBasicState, BeltBatchClassification, BeltClassificationResult,
    BeltEndpoints, BeltItemPosition, BeltRunResult, BeltSleepArrays,
};
pub use buffer::{
    BeltSink, BeltSource, Buffer, BufferRef, ConnectionBuffer, ConnectionBufferArrays,
    ConnectionBufferId, InputItemBuffer, InputStackBuffer, OutputBatch, OutputItemBuffer,
    OutputStackBuffer,
};
pub use router::{
    Router, RouterArrays, RouterBatchClassification, RouterClassificationResult, RouterPortKind,
};
pub use stack::{MultiStack, Stack};
pub use storage::{ObservedStorageState, Storage, StorageMode};

// Re-export ID types from factory-types for convenience
pub use factory_types::{BeltId, RouterId, StorageId};
