//! Tests for the `DroneNetworkId` generation sidecar (#83 Part B).
//!
//! factory-spatial Step 5c-ii (Pass 3, §3.2): the `DroneNetworkId`
//! half of `factory-core`'s in-`src` `orchestrator.rs::
//! world_network_sidecar_tests` is *genuinely spatial* — it drives
//! `SpatialSim::{add_drone_network, validate_drone_network_ref,
//! drone_network_generations}` and the combined save (the
//! `drone_network_generations` sidecar moved off `Universe` onto
//! `SpatialSim` in 5a-i). A factory-core in-`src` `#[cfg(test)]`
//! module can't drive `SpatialSim` (the verified dev-dep cycle), so
//! it relocates here as a `factory-spatial` integration test (single
//! `factory_core` instance ⇒ the dev-dep type-split does not arise).
//! Bodies/assertions are **verbatim `9dde7f1`**; only the round-trip
//! *vehicle* (`Universe::{to_save_bytes,from_save_bytes,
//! validate_drone_network_ref}` + the `drone_network_generations`
//! field → the paired `SpatialSim` API) and the crate paths changed.
//! The PowerNetworkId half stays core-only in
//! `factory-core/src/world/orchestrator.rs` (§3.1).

use factory_core::world::{StaleRefError, Universe};
use factory_spatial::SpatialSim;
use factory_types::DroneNetworkId;

// ---------- DroneNetworkId ----------

fn current_drone_generation(spatial: &SpatialSim, id: DroneNetworkId) -> Option<u16> {
    spatial.drone_network_generations().get(id.idx()).copied()
}

#[test]
fn drone_fresh_allocate_starts_at_generation_zero() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let _world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let id = spatial.add_drone_network();
    assert_eq!(current_drone_generation(&spatial, id), Some(0));
}

#[test]
fn drone_multiple_allocates_grow_sidecar_without_bumping() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let _world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let a = spatial.add_drone_network();
    let b = spatial.add_drone_network();
    let c = spatial.add_drone_network();
    assert_eq!(current_drone_generation(&spatial, a), Some(0));
    assert_eq!(current_drone_generation(&spatial, b), Some(0));
    assert_eq!(current_drone_generation(&spatial, c), Some(0));
    assert_eq!(spatial.drone_network_generations().len(), 3);
}

#[test]
fn drone_validate_accepts_current_generation() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let _world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let id = spatial.add_drone_network();
    spatial.validate_drone_network_ref(id, 0).unwrap();
}

#[test]
fn drone_validate_rejects_generation_mismatch_on_live_slot() {
    // With no remove path today, synthesize a mismatch by claiming
    // a non-zero generation on a freshly-allocated slot.
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let _world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let id = spatial.add_drone_network();
    let err = spatial.validate_drone_network_ref(id, 7).unwrap_err();
    match err {
        StaleRefError::Mismatch {
            claimed_generation,
            current_generation,
            ..
        } => {
            assert_eq!(claimed_generation, 7);
            assert_eq!(current_generation, 0);
        }
        StaleRefError::NotFound { .. } => panic!("expected Mismatch, got NotFound"),
    }
}

#[test]
fn drone_validate_rejects_out_of_range_with_not_found() {
    let mut universe = Universe::new();
    let spatial = SpatialSim::new();
    let _world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let bogus = DroneNetworkId::new(99);
    let err = spatial.validate_drone_network_ref(bogus, 0).unwrap_err();
    assert!(matches!(err, StaleRefError::NotFound { .. }));
}

#[test]
fn drone_rkyv_roundtrip_preserves_sidecar() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let _world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let a = spatial.add_drone_network();
    let b = spatial.add_drone_network();

    let bytes = spatial.to_save_bytes(&universe).unwrap();
    let (_restored_universe, restored) = SpatialSim::from_save_bytes(&bytes).unwrap();
    assert_eq!(current_drone_generation(&restored, a), Some(0));
    assert_eq!(current_drone_generation(&restored, b), Some(0));
    assert!(restored.validate_drone_network_ref(a, 0).is_ok());
    assert!(restored.validate_drone_network_ref(b, 0).is_ok());
}
