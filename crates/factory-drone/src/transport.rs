//! Transport distance calculation for drone logistics.
//!
//! Computes the transport mode and distance between two [`GlobalPosition`]s,
//! delegating to the local frame when both positions are in the same world
//! and to the world-space metric when they are not.
//!
//! Cost configuration and registries are in [`crate::transport_cost`].

use factory_spatial_types::{Fixed, GlobalPosition};
use factory_types::TransportMode;

// =============================================================================
// TransportDistance
// =============================================================================

/// Distance between two stations, carrying the transport mode that applies.
///
/// `Local` is Euclidean in the shared local frame (same world). `Global` is
/// Euclidean in Universe-space between the two owning worlds.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum TransportDistance {
    /// Intra-world flight. Distance is in the local frame.
    Local(Fixed),
    /// Cross-world flight. Distance is between the two worlds.
    Global(Fixed),
}

impl TransportDistance {
    /// Computes the transport distance between two positions.
    ///
    /// - Same world → `Local(local_dist)`
    /// - Different worlds → `Global(world_dist)`
    ///
    /// Because the frame is chosen by world-equality, the returned f32 is
    /// always in a single well-defined metric.
    pub fn between(from: &GlobalPosition, to: &GlobalPosition) -> Self {
        if from.same_world(to) {
            Self::Local(from.local.distance_to(&to.local))
        } else {
            Self::Global(from.world.distance_to(&to.world))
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

#[cfg(test)]
mod tests {
    use super::*;
    use factory_spatial_types::{LocalCoords, WorldCoords};

    #[test]
    fn same_world_is_local() {
        let a = GlobalPosition::at_origin(0, 0);
        let b = GlobalPosition::at_origin(3, 4);
        match TransportDistance::between(&a, &b) {
            // 3-4-5 is an exact Pythagorean triple.
            TransportDistance::Local(d) => assert_eq!(d, Fixed::from_int(5)),
            other => panic!("expected Local, got {other:?}"),
        }
    }

    #[test]
    fn different_worlds_is_global() {
        let a = GlobalPosition::new(WorldCoords::new(0, 0, 0), LocalCoords::new(10, 10));
        let b = GlobalPosition::new(WorldCoords::new(3, 4, 0), LocalCoords::new(0, 0));
        match TransportDistance::between(&a, &b) {
            TransportDistance::Global(d) => {
                // Local coords are ignored for cross-world. 3-4-5 exact.
                assert_eq!(d, Fixed::from_int(5));
            }
            other => panic!("expected Global, got {other:?}"),
        }
    }
}
