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
    BeltSink, BeltSource, BufferFilter, BufferRef, BufferSlotInfo, ConnectionBufferArrays,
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
pub use storage::{ObservedStorageState, SlotFilter, Storage, StorageMode};
pub use storage_arrays::StorageArrays;

/// Re-exports of internal types for cross-crate testing.
///
/// These types are implementation details and not part of the stable
/// public API. The module is unconditionally `pub` because the types
/// inside are already `pub` in their own modules — gating the re-export
/// behind a feature would have only hidden the convenient grouping, not
/// the underlying types. Production callers should not import from this
/// module; consider it advanced/internal use.
pub mod testing {
    pub use super::belt_endpoints::{BeltEndpoints, SinkEndpoint};
    pub use super::buffer::{InputItemBuffer, OutputItemBuffer};
}
