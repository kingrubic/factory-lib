//! Transport distance calculation for drone logistics.
//!
//! Determines whether transport between two stations is local (same global
//! position) or global (cross-position), and computes the Euclidean distance.
//!
//! Cost configuration and registries are in [`super::config`].

use factory_types::{Coordinates, TransportMode, WorldCoords};

// =============================================================================
// TransportDistance
// =============================================================================

/// Distance between two stations, determining the transport mode.
///
/// Local transport is for intra-World flights (same world, any position).
/// Global transport is for cross-World flights (different worlds).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum TransportDistance {
    /// Intra-World flight: uses local coords and local cost.
    Local(f32),
    /// Cross-World flight: uses World coords and global cost.
    Global(f32),
}

impl TransportDistance {
    /// Computes the transport distance for an intra-World flight.
    ///
    /// Uses `Coordinates::distance_to` for stations at the same global
    /// position, or falls back to `global_distance_to` for stations at
    /// different global positions within the same World. Intra-World
    /// flights always use Local transport mode.
    pub fn within_world(from: &Coordinates, to: &Coordinates) -> Self {
        // Within a World, the stations may be at different global tile positions.
        // Use whichever distance metric applies — both map to Local transport.
        let d = from
            .distance_to(to)
            .unwrap_or_else(|| from.global_distance_to(to));
        Self::Local(d)
    }

    /// Computes the transport distance for a cross-World flight using
    /// World positions in Universe coordinate space.
    pub fn across_worlds(from: &WorldCoords, to: &WorldCoords) -> Self {
        Self::Global(from.distance_to(to))
    }

    /// Computes the transport distance between two coordinate positions
    /// (legacy API used by single-World scheduling code).
    ///
    /// Same global position → `Local`, different global position → `Global`.
    /// Callers with World context should prefer `within_world` / `across_worlds`.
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn within_world_always_local() {
        // Same global position
        let a = Coordinates::new(0, 0);
        let b = Coordinates::new(10, 0);
        assert!(matches!(
            TransportDistance::within_world(&a, &b),
            TransportDistance::Local(_)
        ));

        // Different global position — still Local within the same World
        let a = Coordinates::with_global(0, 0, 0, 0, 0);
        let b = Coordinates::with_global(0, 0, 5, 0, 0);
        assert!(matches!(
            TransportDistance::within_world(&a, &b),
            TransportDistance::Local(_)
        ));
    }

    #[test]
    fn across_worlds_always_global() {
        let a = WorldCoords::new(0, 0, 0);
        let b = WorldCoords::new(10, 0, 0);
        let d = TransportDistance::across_worlds(&a, &b);
        assert!(matches!(d, TransportDistance::Global(_)));
        if let TransportDistance::Global(dist) = d {
            assert!((dist - 10.0).abs() < 0.001);
        }
    }
}
