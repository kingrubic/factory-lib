//! Core logistics primitives and data structures for moving item stacks.

pub mod belt;
pub mod belt_endpoints;
pub mod belt_sleep;
pub mod buffer;
pub mod config;
pub mod router;
pub mod stack;
pub mod storage;

// Re-export the main types for easier access
pub use belt::{Belt, BeltItemPosition};
pub use belt_endpoints::{
    BeltAdvanceResult, BeltBasicState, BeltBatchClassification, BeltClassificationResult,
    BeltEndpoints, BeltRunResult, SinkEndpoint,
};
pub use belt_sleep::BeltSleepArrays;
pub use buffer::{
    BeltSink, BeltSource, Buffer, BufferRef, ConnectionBuffer, ConnectionBufferArrays,
    ConnectionBufferId, InputItemBuffer, InputStackBuffer, ItemBufferBeltSink, OutputBatch,
    OutputItemBuffer, OutputStackBuffer,
};
pub use config::{SlotLimitConfig, SlotLimitConfigRegistry, StackSizeConfig};
pub(crate) use router::RouterPort;
pub use router::{
    PortDirection, Router, RouterArrays, RouterBatchClassification, RouterClassificationResult,
    RouterInfo, RouterPortKind,
};
pub use stack::{MultiStack, Stack};
pub use storage::{ObservedStorageState, Storage, StorageBeltSink, StorageMode};
