//! Generation-sidecar validation helpers and the generic stale-ref error.
//!
//! Wire-reachable mutation handlers run an external ref's claimed
//! generation through `Universe::validate_*_ref` before threading the
//! resulting raw ref into a mutation method. Validation is a side-effect
//! check at one boundary (wire ingress, under the segment lock); raw refs
//! are trusted past that point because every external-ref entry path in
//! the codebase routes through that boundary by construction.
//!
//! This module exposes the generic primitives every `validate_*_ref`
//! method shares — the bounds + liveness + generation comparison and the
//! `StaleRefError` taxonomy — so each per-entity validate method is just
//! the container lookup wrapped around them.

use factory_types::DenseId;

use crate::utils::dense_map::DenseMap;
use crate::utils::soa_lifecycle::TombstonedArrays;

/// Generic three-step generation check.
///
/// Every `Universe::validate_*_ref` method ends in the same dance: confirm
/// the slot exists, confirm the slot is alive, compare generations. This
/// collapses the branches into one place so the `NotFound` / `Mismatch`
/// policy lives once.
///
/// Callers that already have a tombstoned-SoA container should prefer
/// [`check_tombstoned_generation`]; this primitive exists for the lookup
/// shapes that don't fit (segment-local fluid networks, universe-level
/// `DenseMap` + bare-`Vec<u16>` sidecars).
#[inline]
pub(super) fn check_generation_parts<R: Copy>(
    current_generation: Option<u16>,
    is_alive: bool,
    r: R,
    claimed_generation: u16,
) -> Result<(), StaleRefError<R>> {
    let Some(current_generation) = current_generation else {
        return Err(StaleRefError::NotFound {
            r,
            claimed_generation,
        });
    };
    if !is_alive {
        return Err(StaleRefError::NotFound {
            r,
            claimed_generation,
        });
    }
    if current_generation != claimed_generation {
        return Err(StaleRefError::Mismatch {
            r,
            claimed_generation,
            current_generation,
        });
    }
    Ok(())
}

/// Validates the generation of a slot in a tombstoned SoA container.
///
/// Wraps [`check_generation_parts`] for any container that impls
/// [`TombstonedArrays`] — i.e. every segment-local and universe-level
/// bespoke-SoA storage. Used by both `validate_*_ref` cohorts (segment-local
/// and universe-level) so the only thing each call site has to provide is the
/// container reference and the typed id.
///
/// The container's generation is lowered to `u16` via `Into` (#135): the wire
/// `claimed_generation` is a `u16` and stays one. For the default `u16`
/// containers this is the reflexive identity; for a typed column (e.g.
/// `SegmentStationArrays::Generation = StationGeneration`) it is the
/// `#[repr(transparent)]` no-op unwrap. The bound lives here, not on the trait,
/// so #76's future "widen a sidecar to `u32`" stays open.
#[inline]
pub(super) fn check_tombstoned_generation<C, R>(
    container: &C,
    r: R,
    id: C::Id,
    claimed_generation: u16,
) -> Result<(), StaleRefError<R>>
where
    C: TombstonedArrays,
    C::Generation: Into<u16>,
    R: Copy,
{
    check_generation_parts(
        container.generation(id.to_index()).map(Into::into),
        container.is_valid(id),
        r,
        claimed_generation,
    )
}

/// Validates the generation of a `DenseMap` slot against a parallel
/// `Vec<u16>` sidecar. Used by the universe-level `PowerNetworkId` and
/// `DroneNetworkId` validates, which don't have a `TombstonedArrays` impl
/// because their storage shape (DenseMap of structs + sibling generations
/// vec) predates the bespoke-SoA umbrella.
//
// Currently only invoked by tests — the only `validate_*_ref`s that lean on
// this helper (power_network / drone_network) don't have wire consumers
// yet. The gate comes off when one does.
// factory-spatial Step 5c-ii: `pub` STAY-core seam — the relocated
// `factory_spatial::SpatialSim::validate_drone_network_ref` (it owns
// the moved `drone_networks` / `drone_network_generations`) calls this
// cross-crate. Pure visibility promotion, zero behavior (diff-gate
// audited). Re-exported from `factory_core::world` (see `world::mod`).
#[inline]
pub fn check_dense_map_generation<K, V, R>(
    map: &DenseMap<K, V>,
    generations: &[u16],
    r: R,
    id: K,
    claimed_generation: u16,
) -> Result<(), StaleRefError<R>>
where
    K: DenseId,
    R: Copy,
{
    let current_generation = generations.get(id.to_index()).copied();
    check_generation_parts(
        current_generation,
        map.contains_key(id),
        r,
        claimed_generation,
    )
}

/// Generic stale-ref error.
///
/// `Mismatch` is emitted when the slot is currently occupied but the
/// caller's claimed generation does not match the server's current
/// sidecar value. `NotFound` covers the cases where the segment doesn't
/// exist, the slot index is out of range, or the slot is currently
/// empty (freed without reuse). Both are stale-ref failures from the
/// caller's perspective; wire handlers treat them uniformly by asking
/// the client to refetch state and retry.
///
/// Field naming is deliberate: `claimed` names the caller's assertion,
/// `current` names the server's state at validation time. "Old"/"new"
/// are relative terms that force the reader to re-derive the meaning on
/// every sighting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StaleRefError<R> {
    /// Slot is occupied but generation doesn't match.
    Mismatch {
        r: R,
        claimed_generation: u16,
        current_generation: u16,
    },
    /// Segment missing, slot out of range, or slot freed without reuse.
    NotFound { r: R, claimed_generation: u16 },
}
