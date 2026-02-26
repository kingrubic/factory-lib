//! Transport distance calculation for drone logistics.
//!
//! Determines whether transport between two stations is local (same global
//! position) or global (cross-position), and computes the Euclidean distance.
//!
//! Cost configuration and registries are in [`super::config`].

use factory_types::{Coordinates, TransportMode};

// =============================================================================
// TransportDistance
// =============================================================================

/// Distance between two stations, determining the transport mode.
///
/// Local distance means same global position — only Local transport is allowed.
/// Global distance means different global position — only Global transport is allowed.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum TransportDistance {
    /// Same global position: local Euclidean distance. Uses Local transport.
    Local(f32),
    /// Different global position: global-space Euclidean distance. Uses Global transport.
    Global(f32),
}

impl TransportDistance {
    /// Computes the transport distance between two coordinate positions.
    ///
    /// Same global position → `Local` (Euclidean local distance).
    /// Different global position → `Global` (Euclidean global distance).
    pub fn between(from: &Coordinates, to: &Coordinates) -> Self {
        if let Some(local) = from.distance_to(to) {
            Self::Local(local)
        } else {
            Self::Global(from.global_distance_to(to))
        }
    }

    /// Returns the transport mode implied by this distance variant.
    pub fn mode(&self) -> TransportMode {
        match self {
            Self::Local(_) => TransportMode::Local,
            Self::Global(_) => TransportMode::Global,
        }
    }
}
