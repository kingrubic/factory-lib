//! Core logistics primitives and data structures for moving item stacks.

pub mod belt;
pub mod buffer;
pub mod buffered_connection;
pub mod connection_buffer;
pub mod router;
pub mod stack;
pub mod storage;

// Re-export the main types for easier access
pub use belt::{
    Belt, BeltAdvanceResult, BeltBasicState, BeltBatchClassification, BeltClassificationResult,
    BeltEndpoints, BeltRunResult, BeltSleepArrays,
};
pub use buffer::{BeltSink, BeltSource, Buffer};
pub use buffered_connection::{BufferedInputConnection, BufferedOutputConnection};
pub use connection_buffer::{
    BufferRef, ConnectionBuffer, ConnectionBufferArrays, ConnectionBufferId,
};
pub use router::{
    Router, RouterArrays, RouterBatchClassification, RouterBuffer, RouterClassificationResult,
    RouterConnectionArrays, RouterConnectionId, RouterPortKind,
};
pub use stack::Stack;
pub use storage::{Storage, StorageMode};

// Re-export ID types from factory-types for convenience
pub use factory_types::{BeltId, RouterId, StorageId};
