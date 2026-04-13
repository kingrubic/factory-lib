//! Core logistics primitives and data structures for moving item stacks.

pub mod belt;
pub(crate) mod belt_endpoints;
pub mod belt_sleep;
pub mod buffer;
pub mod config;
pub mod router;
pub mod stack;
pub mod storage;
pub mod storage_arrays;

// Re-export the main types for easier access
pub use belt::{Belt, BeltItemPosition};
pub use belt_endpoints::{
    BeltAdvanceResult, BeltBasicState, BeltBatchClassification, BeltClassificationResult,
    BeltRunResult,
};
pub use belt_sleep::BeltSleepArrays;
pub use buffer::{
    BeltSink, BeltSource, Buffer, BufferFilter, BufferRef, BufferSlotInfo, ConnectionBufferArrays,
    InputStackBuffer, OutputBatch, OutputStackBuffer,
};
pub use config::{SlotLimitConfig, SlotLimitConfigRegistry, StackSizeConfig};
pub use factory_types::ConnectionBufferId;
pub(crate) use router::RouterPort;
pub use router::{
    PortDirection, ReassignResult, RouterArrays, RouterBatchClassification,
    RouterClassificationResult, RouterInfo, RouterPortKind, RouterPortSlot,
};
pub use stack::{MultiStack, Stack};
pub use storage::{ObservedStorageState, Storage, StorageMode};
pub use storage_arrays::StorageArrays;

/// Re-exports of internal types for cross-crate testing.
///
/// These types are implementation details and not part of the stable public API.
/// Enabled via the `testing` feature or in `#[cfg(test)]` builds.
#[cfg(any(test, feature = "testing"))]
pub mod testing {
    pub use super::belt_endpoints::{BeltEndpoints, SinkEndpoint};
    pub use super::buffer::{InputItemBuffer, OutputItemBuffer};
}
