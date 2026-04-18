//! Wire-ref validation newtypes and the generic stale-ref error.
//!
//! Infrastructure for the per-entity generation sidecar ABA defense
//! (umbrella #72, prototype #76). Wire-reachable mutation handlers must
//! consume a `Validated*Ref` rather than a raw ref; the `Validated*Ref`
//! can only be constructed by calling a `Universe::validate_*_ref` method
//! that checks the caller's claimed generation against the current
//! sidecar value.
//!
//! For this prototype only `ValidatedFluidNetworkRef`,
//! `ValidatedStorageRef`, `ValidatedConnectionBufferRef`,
//! `ValidatedRouterRef`, `ValidatedBeltRef`, and `ValidatedFactoryRef`
//! exist, and no wire handler consumes them yet — the types are here so
//! the pattern and shape are settled once the bespoke-SoA track is
//! complete.

use factory_types::{
    ActivePowerBufferId, BeltRef, ConnectionBufferRef, CyclicGeneratorId, DenseId, DroneNetworkId,
    EnergyBufferId, FactoryRef, FluidConsumerRef, FluidNetworkRef, FluidNodeRef, FluidProducerRef,
    FluidTankRef, PassiveConsumerId, PassiveFluidSourceRef, PassiveGeneratorId, PowerConsumerRef,
    PowerNetworkId, RouterRef, StationRef, StorageRef,
};

use crate::utils::dense_map::DenseMap;
use crate::utils::soa_lifecycle::TombstonedArrays;

/// Generic five-step ABA validation primitive.
///
/// Every `Universe::validate_*_ref` method runs the same dance: bounds-check the
/// slot, check liveness, compare generations. This collapses the three
/// branches into one place so the `NotFound` / `Mismatch` policy lives once.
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

/// Validates the ABA generation of a slot in a tombstoned SoA container.
///
/// Wraps [`check_generation_parts`] for any container that impls
/// [`TombstonedArrays`] — i.e. every segment-local and universe-level
/// bespoke-SoA storage. Used by both `validate_*_ref` cohorts (segment-local
/// and universe-level) so the only thing each call site has to provide is the
/// container reference and the typed id.
#[inline]
pub(super) fn check_tombstoned_generation<C, R>(
    container: &C,
    r: R,
    id: C::Id,
    claimed_generation: u16,
) -> Result<(), StaleRefError<R>>
where
    C: TombstonedArrays,
    R: Copy,
{
    check_generation_parts(
        container.generation(id.to_index()),
        container.is_valid(id),
        r,
        claimed_generation,
    )
}

/// Validates the ABA generation of a `DenseMap` slot against a parallel
/// `Vec<u16>` sidecar. Used by the universe-level `PowerNetworkId` and
/// `DroneNetworkId` validates, which don't have a `TombstonedArrays` impl
/// because their storage shape (DenseMap of structs + sibling generations
/// vec) predates the bespoke-SoA umbrella.
#[inline]
pub(super) fn check_dense_map_generation<K, V, R>(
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
/// client's claimed generation does not match the server's current
/// sidecar value. `NotFound` covers the cases where the segment doesn't
/// exist, the slot index is out of range, or the slot is currently
/// empty (freed without reuse). Both are stale-ref failures from the
/// client's perspective; wire handlers treat them uniformly by asking
/// the client to refetch state and retry.
///
/// Field naming is deliberate: `claimed` names the client's assertion,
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

/// Unforgeable wrapper over `FluidNetworkRef` proving that a wire
/// request's claimed generation has been checked against the server's
/// sidecar. Construct via `Universe::validate_fluid_network_ref`.
///
/// Intentionally **not** `Copy` or `Clone` — callers should not smuggle
/// validated refs across code paths that haven't proven the invariant
/// holds at the point of use.
///
/// Module-private to `universe`: exported only so `Universe::validate_*_ref`
/// can return it, and so wire handlers in `universe` can consume it. If a
/// concrete caller outside `universe` needs it later, promote to `pub`
/// then.
// No wire handler consumes `ValidatedFluidNetworkRef` yet — this is
// prototype infrastructure for #76 so the pattern shape is settled before
// later migrations inherit it. Suppress dead-code in non-test builds; the
// inline `sidecar_tests` module in `fluid_api.rs` exercises every item.
// TODO(#86): remove this gate when the first wire handler consumes
// `ValidatedFluidNetworkRef`.
#[cfg_attr(not(test), allow(dead_code))]
#[derive(Debug)]
pub(super) struct ValidatedFluidNetworkRef(FluidNetworkRef);

// TODO(#86): remove this gate alongside the struct gate above.
#[cfg_attr(not(test), allow(dead_code))]
impl ValidatedFluidNetworkRef {
    pub(super) fn new(r: FluidNetworkRef) -> Self {
        Self(r)
    }

    pub(super) fn raw(&self) -> FluidNetworkRef {
        self.0
    }
}

/// Unforgeable wrapper over `StorageRef` proving that a wire request's
/// claimed generation has been checked against the server's per-slot
/// sidecar inside `StorageArrays`. Construct via
/// `Universe::validate_storage_ref`.
///
/// Intentionally **not** `Copy` or `Clone` — callers should not smuggle
/// validated refs across code paths that haven't proven the invariant
/// holds at the point of use.
///
/// Module-private to `universe`: exported only so `Universe::validate_storage_ref`
/// can return it, and so wire handlers in `universe` can consume it. If a
/// concrete caller outside `universe` needs it later, promote to `pub` then.
//
// No wire handler consumes `ValidatedStorageRef` yet — this is infrastructure
// for #77 so the pattern shape is settled before the remaining umbrella
// migrations inherit it. Suppress dead-code in non-test builds; the inline
// `storage_sidecar_tests` module in `mutation.rs` exercises every item.
// TODO(#86): remove this gate when the first wire handler consumes
// `ValidatedStorageRef`.
#[cfg_attr(not(test), allow(dead_code))]
#[derive(Debug)]
pub(super) struct ValidatedStorageRef(StorageRef);

// TODO(#86): remove this gate alongside the struct gate above.
#[cfg_attr(not(test), allow(dead_code))]
impl ValidatedStorageRef {
    pub(super) fn new(r: StorageRef) -> Self {
        Self(r)
    }

    pub(super) fn raw(&self) -> StorageRef {
        self.0
    }
}

/// Unforgeable wrapper over `ConnectionBufferRef` proving that a wire
/// request's claimed generation has been checked against the server's
/// per-slot sidecar inside `ConnectionBufferArrays`. Construct via
/// `Universe::validate_connection_buffer_ref`.
///
/// Intentionally **not** `Copy` or `Clone` — callers should not smuggle
/// validated refs across code paths that haven't proven the invariant
/// holds at the point of use.
///
/// Module-private to `universe`: exported only so
/// `Universe::validate_connection_buffer_ref` can return it, and so wire
/// handlers in `universe` can consume it. If a concrete caller outside
/// `universe` needs it later, promote to `pub` then.
//
// No wire handler consumes `ValidatedConnectionBufferRef` yet — this is
// infrastructure for #78 so the pattern shape is settled before the
// remaining umbrella migrations inherit it. Suppress dead-code in non-test
// builds; the inline `connection_buffer_sidecar_tests` module in
// `mutation.rs` exercises every item.
// TODO(#86): remove this gate when the first wire handler consumes
// `ValidatedConnectionBufferRef`.
#[cfg_attr(not(test), allow(dead_code))]
#[derive(Debug)]
pub(super) struct ValidatedConnectionBufferRef(ConnectionBufferRef);

// TODO(#86): remove this gate alongside the struct gate above.
#[cfg_attr(not(test), allow(dead_code))]
impl ValidatedConnectionBufferRef {
    pub(super) fn new(r: ConnectionBufferRef) -> Self {
        Self(r)
    }

    pub(super) fn raw(&self) -> ConnectionBufferRef {
        self.0
    }
}

/// Unforgeable wrapper over `RouterRef` proving that a wire request's
/// claimed generation has been checked against the server's per-slot
/// sidecar inside `RouterArrays`. Construct via
/// `Universe::validate_router_ref`.
///
/// Intentionally **not** `Copy` or `Clone` — callers should not smuggle
/// validated refs across code paths that haven't proven the invariant
/// holds at the point of use.
///
/// Module-private to `universe`: exported only so
/// `Universe::validate_router_ref` can return it, and so wire handlers in
/// `universe` can consume it. If a concrete caller outside `universe` needs it
/// later, promote to `pub` then.
//
// No wire handler consumes `ValidatedRouterRef` yet — this is
// infrastructure for #79 so the pattern shape is settled before the
// remaining umbrella migrations inherit it. Suppress dead-code in non-test
// builds; the inline `router_sidecar_tests` module in `orchestrator.rs`
// exercises every item.
// TODO(#86): remove this gate when the first wire handler consumes
// `ValidatedRouterRef`.
#[cfg_attr(not(test), allow(dead_code))]
#[derive(Debug)]
pub(super) struct ValidatedRouterRef(RouterRef);

// TODO(#86): remove this gate alongside the struct gate above.
#[cfg_attr(not(test), allow(dead_code))]
impl ValidatedRouterRef {
    pub(super) fn new(r: RouterRef) -> Self {
        Self(r)
    }

    pub(super) fn raw(&self) -> RouterRef {
        self.0
    }
}

/// Unforgeable wrapper over `BeltRef` proving that a wire request's
/// claimed generation has been checked against the server's per-slot
/// sidecar inside `BeltSleepArrays`. Construct via
/// `Universe::validate_belt_ref`.
///
/// Intentionally **not** `Copy` or `Clone` — callers should not smuggle
/// validated refs across code paths that haven't proven the invariant
/// holds at the point of use.
///
/// Module-private to `universe`: exported only so
/// `Universe::validate_belt_ref` can return it, and so wire handlers in
/// `universe` can consume it. If a concrete caller outside `universe` needs
/// it later, promote to `pub` then.
//
// No wire handler consumes `ValidatedBeltRef` yet — this is
// infrastructure for #80 so the pattern shape is settled before the
// remaining umbrella migrations inherit it. Suppress dead-code in
// non-test builds; the inline `belt_sidecar_tests` module in
// `orchestrator.rs` exercises every item.
// TODO(#86): remove this gate when the first wire handler consumes
// `ValidatedBeltRef`.
#[cfg_attr(not(test), allow(dead_code))]
#[derive(Debug)]
pub(super) struct ValidatedBeltRef(BeltRef);

// TODO(#86): remove this gate alongside the struct gate above.
#[cfg_attr(not(test), allow(dead_code))]
impl ValidatedBeltRef {
    pub(super) fn new(r: BeltRef) -> Self {
        Self(r)
    }

    pub(super) fn raw(&self) -> BeltRef {
        self.0
    }
}

/// Unforgeable wrapper over `FactoryRef` proving that a wire request's
/// claimed generation has been checked against the server's per-slot
/// sidecar inside `FactoryArrays`. Construct via
/// `Universe::validate_factory_ref`.
///
/// Intentionally **not** `Copy` or `Clone` — callers should not smuggle
/// validated refs across code paths that haven't proven the invariant
/// holds at the point of use.
///
/// Module-private to `universe`: exported only so
/// `Universe::validate_factory_ref` can return it, and so wire handlers in
/// `universe` can consume it. If a concrete caller outside `universe` needs
/// it later, promote to `pub` then.
//
// No wire handler consumes `ValidatedFactoryRef` yet — this is
// infrastructure for #81 so the pattern shape is settled before wire
// mutation handlers adopt it. Suppress dead-code in non-test builds;
// the inline `factory_sidecar_tests` module in `orchestrator.rs`
// exercises every item.
// TODO(#86): remove this gate when the first wire handler consumes
// `ValidatedFactoryRef`.
#[cfg_attr(not(test), allow(dead_code))]
#[derive(Debug)]
pub(super) struct ValidatedFactoryRef(FactoryRef);

// TODO(#86): remove this gate alongside the struct gate above.
#[cfg_attr(not(test), allow(dead_code))]
impl ValidatedFactoryRef {
    pub(super) fn new(r: FactoryRef) -> Self {
        Self(r)
    }

    pub(super) fn raw(&self) -> FactoryRef {
        self.0
    }
}

/// Unforgeable wrapper over `FluidTankRef` proving that a wire request's
/// claimed generation has been checked against the server's per-slot
/// sidecar inside `FluidTankArrays`. Construct via
/// `Universe::validate_fluid_tank_ref`.
///
/// Intentionally **not** `Copy` or `Clone` — callers should not smuggle
/// validated refs across code paths that haven't proven the invariant
/// holds at the point of use.
///
/// Module-private to `universe`: exported only so
/// `Universe::validate_fluid_tank_ref` can return it, and so wire handlers
/// in `universe` can consume it.
//
// No wire handler consumes `ValidatedFluidTankRef` yet — this is
// infrastructure for #82 so the pattern shape is settled before the
// protocol migration (#75) lands wire-reachable fluid tank mutations.
// Suppress dead-code in non-test builds; the inline
// `fluid_tank_sidecar_tests` module in `fluid_api.rs` exercises every
// item.
// TODO(#86): remove this gate when the first wire handler consumes
// `ValidatedFluidTankRef`.
#[cfg_attr(not(test), allow(dead_code))]
#[derive(Debug)]
pub(super) struct ValidatedFluidTankRef(FluidTankRef);

// TODO(#86): remove this gate alongside the struct gate above.
#[cfg_attr(not(test), allow(dead_code))]
impl ValidatedFluidTankRef {
    pub(super) fn new(r: FluidTankRef) -> Self {
        Self(r)
    }

    pub(super) fn raw(&self) -> FluidTankRef {
        self.0
    }
}

/// Wrapper over `FluidNodeRef` proving that a wire request's claimed node ID
/// exists in the target segment's `FluidNodeGraph`. Construct via
/// `Universe::validate_fluid_node_ref`.
///
/// **Does NOT prove identity.** Fluid nodes use a monotonic ID counter
/// (no slot reuse), so generation bumps are structurally impossible and
/// today's validator only checks existence — a claimed generation is
/// accepted as-is. When a future slot-reusing allocator lands, this
/// wrapper will also prove identity (generation match) and the sibling
/// `ValidatedFluidTankRef` / `ValidatedPassiveFluidSourceRef` invariant
/// will hold. Until then, callers should treat this as "existence
/// checked" and not lean on identity guarantees.
#[cfg_attr(not(test), allow(dead_code))]
#[derive(Debug)]
pub(super) struct ValidatedFluidNodeRef(FluidNodeRef);

#[cfg_attr(not(test), allow(dead_code))]
impl ValidatedFluidNodeRef {
    pub(super) fn new(r: FluidNodeRef) -> Self {
        Self(r)
    }

    pub(super) fn raw(&self) -> FluidNodeRef {
        self.0
    }
}

/// Unforgeable wrapper over `FluidConsumerRef` proving that a wire
/// request's claimed generation has been checked against the server's
/// per-slot sidecar inside `FluidConsumerBufferArrays`. Construct via
/// `Universe::validate_fluid_consumer_ref`.
///
/// Intentionally **not** `Copy` or `Clone` — callers should not smuggle
/// validated refs across code paths that haven't proven the invariant
/// holds at the point of use.
///
/// Module-private to `universe`: exported only so
/// `Universe::validate_fluid_consumer_ref` can return it, and so wire
/// handlers in `universe` can consume it.
//
// No wire handler consumes `ValidatedFluidConsumerRef` yet — this is
// infrastructure for #90 so the pattern shape is settled before the
// protocol migration lands wire-reachable fluid buffer mutations.
// Suppress dead-code in non-test builds; the inline
// `fluid_consumer_sidecar_tests` module in `fluid_api.rs` exercises
// every item.
// TODO(#86): remove this gate when the first wire handler consumes
// `ValidatedFluidConsumerRef`.
#[cfg_attr(not(test), allow(dead_code))]
#[derive(Debug)]
pub(super) struct ValidatedFluidConsumerRef(FluidConsumerRef);

// TODO(#86): remove this gate alongside the struct gate above.
#[cfg_attr(not(test), allow(dead_code))]
impl ValidatedFluidConsumerRef {
    pub(super) fn new(r: FluidConsumerRef) -> Self {
        Self(r)
    }

    pub(super) fn raw(&self) -> FluidConsumerRef {
        self.0
    }
}

/// Unforgeable wrapper over `FluidProducerRef` proving that a wire
/// request's claimed generation has been checked against the server's
/// per-slot sidecar inside `FluidProducerBufferArrays`. Construct via
/// `Universe::validate_fluid_producer_ref`.
///
/// See [`ValidatedFluidConsumerRef`] for the full rationale; this type
/// is the symmetric producer-side equivalent.
// TODO(#86): remove this gate when the first wire handler consumes
// `ValidatedFluidProducerRef`.
#[cfg_attr(not(test), allow(dead_code))]
#[derive(Debug)]
pub(super) struct ValidatedFluidProducerRef(FluidProducerRef);

// TODO(#86): remove this gate alongside the struct gate above.
#[cfg_attr(not(test), allow(dead_code))]
impl ValidatedFluidProducerRef {
    pub(super) fn new(r: FluidProducerRef) -> Self {
        Self(r)
    }

    pub(super) fn raw(&self) -> FluidProducerRef {
        self.0
    }
}

/// Unforgeable wrapper over `PassiveFluidSourceRef` proving that a wire
/// request's claimed generation has been checked against the server's
/// per-slot sidecar inside `PassiveFluidSourceArrays`. Construct via
/// `Universe::validate_passive_fluid_source_ref`.
///
/// Intentionally **not** `Copy` or `Clone` — callers should not smuggle
/// validated refs across code paths that haven't proven the invariant
/// holds at the point of use.
///
/// Module-private to `universe`: exported only so
/// `Universe::validate_passive_fluid_source_ref` can return it, and so wire
/// handlers in `universe` can consume it.
//
// No wire handler consumes `ValidatedPassiveFluidSourceRef` yet — this
// is infrastructure for #82 so the pattern shape is settled before the
// protocol migration (#75) lands wire-reachable passive fluid source
// mutations. Suppress dead-code in non-test builds; the inline
// `passive_fluid_source_sidecar_tests` module in `fluid_api.rs`
// exercises every item.
// TODO(#86): remove this gate when the first wire handler consumes
// `ValidatedPassiveFluidSourceRef`.
#[cfg_attr(not(test), allow(dead_code))]
#[derive(Debug)]
pub(super) struct ValidatedPassiveFluidSourceRef(PassiveFluidSourceRef);

// TODO(#86): remove this gate alongside the struct gate above.
#[cfg_attr(not(test), allow(dead_code))]
impl ValidatedPassiveFluidSourceRef {
    pub(super) fn new(r: PassiveFluidSourceRef) -> Self {
        Self(r)
    }

    pub(super) fn raw(&self) -> PassiveFluidSourceRef {
        self.0
    }
}

/// Unforgeable wrapper over `PowerConsumerRef` proving that a wire
/// request's claimed generation has been checked against the server's
/// per-slot sidecar inside `StationPowerBuffers`. Construct via
/// `Universe::validate_power_consumer_ref`.
///
/// Intentionally **not** `Copy` or `Clone` — callers should not smuggle
/// validated refs across code paths that haven't proven the invariant
/// holds at the point of use.
///
/// Module-private to `universe`: exported only so
/// `Universe::validate_power_consumer_ref` can return it, and so wire
/// handlers in `universe` can consume it.
//
// No wire handler consumes `ValidatedPowerConsumerRef` yet — this is
// infrastructure for #82 so the pattern shape is settled before the
// protocol migration (#75) lands wire-reachable power-buffer slot
// mutations. Clients today don't hold handles to power-buffer slots
// directly (stations are addressed via `StationRef`), so this gate will
// likely persist longer than the fluid ones. Suppress dead-code in
// non-test builds; the inline
// `power_consumer_sidecar_tests` module in `orchestrator.rs` exercises
// every item.
// TODO(#86): remove this gate when the first wire handler consumes
// `ValidatedPowerConsumerRef`.
#[cfg_attr(not(test), allow(dead_code))]
#[derive(Debug)]
pub(super) struct ValidatedPowerConsumerRef(PowerConsumerRef);

// TODO(#86): remove this gate alongside the struct gate above.
#[cfg_attr(not(test), allow(dead_code))]
impl ValidatedPowerConsumerRef {
    pub(super) fn new(r: PowerConsumerRef) -> Self {
        Self(r)
    }

    pub(super) fn raw(&self) -> PowerConsumerRef {
        self.0
    }
}

// =============================================================================
// Universe-level power tombstoned SoA Validated*Refs (#83)
// =============================================================================
//
// These wrap bare universe-level ids directly — there is no `EnergyBufferRef` /
// `PassiveConsumerRef` etc. in factory-types because these entities live on
// `Universe` rather than a segment, so there is no `{ segment, local }` pair to
// carry. Construction goes through `Universe::validate_*_ref` helpers that check
// the caller's claimed generation against the per-slot sidecar inside the
// corresponding SoA container in `universe/power_api.rs`.

/// Unforgeable wrapper over `EnergyBufferId`. Construct via
/// `Universe::validate_energy_buffer_ref`.
// TODO(#86): remove the dead-code gate when a wire handler consumes this.
#[cfg_attr(not(test), allow(dead_code))]
#[derive(Debug)]
pub(super) struct ValidatedEnergyBufferRef(EnergyBufferId);

#[cfg_attr(not(test), allow(dead_code))]
impl ValidatedEnergyBufferRef {
    pub(super) fn new(id: EnergyBufferId) -> Self {
        Self(id)
    }

    pub(super) fn raw(&self) -> EnergyBufferId {
        self.0
    }
}

/// Unforgeable wrapper over `PassiveConsumerId`. Construct via
/// `Universe::validate_passive_consumer_ref`.
// TODO(#86): remove the dead-code gate when a wire handler consumes this.
#[cfg_attr(not(test), allow(dead_code))]
#[derive(Debug)]
pub(super) struct ValidatedPassiveConsumerRef(PassiveConsumerId);

#[cfg_attr(not(test), allow(dead_code))]
impl ValidatedPassiveConsumerRef {
    pub(super) fn new(id: PassiveConsumerId) -> Self {
        Self(id)
    }

    pub(super) fn raw(&self) -> PassiveConsumerId {
        self.0
    }
}

/// Unforgeable wrapper over `ActivePowerBufferId`. Construct via
/// `Universe::validate_active_power_buffer_ref`.
// TODO(#86): remove the dead-code gate when a wire handler consumes this.
#[cfg_attr(not(test), allow(dead_code))]
#[derive(Debug)]
pub(super) struct ValidatedActivePowerBufferRef(ActivePowerBufferId);

#[cfg_attr(not(test), allow(dead_code))]
impl ValidatedActivePowerBufferRef {
    pub(super) fn new(id: ActivePowerBufferId) -> Self {
        Self(id)
    }

    pub(super) fn raw(&self) -> ActivePowerBufferId {
        self.0
    }
}

/// Unforgeable wrapper over `PassiveGeneratorId`. Construct via
/// `Universe::validate_passive_generator_ref`.
// TODO(#86): remove the dead-code gate when a wire handler consumes this.
#[cfg_attr(not(test), allow(dead_code))]
#[derive(Debug)]
pub(super) struct ValidatedPassiveGeneratorRef(PassiveGeneratorId);

#[cfg_attr(not(test), allow(dead_code))]
impl ValidatedPassiveGeneratorRef {
    pub(super) fn new(id: PassiveGeneratorId) -> Self {
        Self(id)
    }

    pub(super) fn raw(&self) -> PassiveGeneratorId {
        self.0
    }
}

/// Unforgeable wrapper over `CyclicGeneratorId`. Construct via
/// `Universe::validate_cyclic_generator_ref`.
// TODO(#86): remove the dead-code gate when a wire handler consumes this.
#[cfg_attr(not(test), allow(dead_code))]
#[derive(Debug)]
pub(super) struct ValidatedCyclicGeneratorRef(CyclicGeneratorId);

#[cfg_attr(not(test), allow(dead_code))]
impl ValidatedCyclicGeneratorRef {
    pub(super) fn new(id: CyclicGeneratorId) -> Self {
        Self(id)
    }

    pub(super) fn raw(&self) -> CyclicGeneratorId {
        self.0
    }
}

/// Unforgeable wrapper over `StationRef` proving that a wire request's
/// claimed generation has been checked against the server's per-slot
/// sidecar inside `SegmentStationArrays`. Construct via
/// `Universe::validate_station_ref`.
///
/// Intentionally **not** `Copy` or `Clone` — callers should not smuggle
/// validated refs across code paths that haven't proven the invariant
/// holds at the point of use.
///
/// Module-private to `universe`: exported only so
/// `Universe::validate_station_ref` can return it, and so wire handlers in
/// `universe` can consume it.
//
// No wire handler consumes `ValidatedStationRef` yet — this is
// infrastructure for the protocol migration (#75), which will land
// wire-reachable station mutations. The underlying ABA defense is
// load-bearing today because `SegmentStationArrays` reuses slots and
// bumps the generation sidecar on reuse. Suppress dead-code in
// non-test builds; the inline `station_sidecar_tests` module in
// `orchestrator.rs` exercises every item.
// TODO(#86): remove this gate when the first wire handler consumes
// `ValidatedStationRef`.
#[cfg_attr(not(test), allow(dead_code))]
#[derive(Debug)]
pub(super) struct ValidatedStationRef(StationRef);

// TODO(#86): remove this gate alongside the struct gate above.
#[cfg_attr(not(test), allow(dead_code))]
impl ValidatedStationRef {
    pub(super) fn new(r: StationRef) -> Self {
        Self(r)
    }

    pub(super) fn raw(&self) -> StationRef {
        self.0
    }
}

// =============================================================================
// Universe-level network id Validated*Refs (#83 Part B)
// =============================================================================
//
// `PowerNetworkId` and `DroneNetworkId` live directly on `Universe` in
// `DenseMap`s with freelist reuse (post-#83 Part B). Allocation goes
// through `PowerNetAlloc` / `DroneNetAlloc`, which bump the per-slot
// generation sidecar on reuse. These wrappers guard the wire-ingress
// lookup path via `Universe::validate_power_network_ref` /
// `validate_drone_network_ref`.

/// Unforgeable wrapper over `PowerNetworkId`. Construct via
/// `Universe::validate_power_network_ref`.
// TODO(#86): remove the dead-code gate when a wire handler consumes this.
#[cfg_attr(not(test), allow(dead_code))]
#[derive(Debug)]
pub(super) struct ValidatedPowerNetworkRef(PowerNetworkId);

#[cfg_attr(not(test), allow(dead_code))]
impl ValidatedPowerNetworkRef {
    pub(super) fn new(id: PowerNetworkId) -> Self {
        Self(id)
    }

    pub(super) fn raw(&self) -> PowerNetworkId {
        self.0
    }
}

/// Unforgeable wrapper over `DroneNetworkId`. Construct via
/// `Universe::validate_drone_network_ref`.
// TODO(#86): remove the dead-code gate when a wire handler consumes this.
#[cfg_attr(not(test), allow(dead_code))]
#[derive(Debug)]
pub(super) struct ValidatedDroneNetworkRef(DroneNetworkId);

#[cfg_attr(not(test), allow(dead_code))]
impl ValidatedDroneNetworkRef {
    pub(super) fn new(id: DroneNetworkId) -> Self {
        Self(id)
    }

    pub(super) fn raw(&self) -> DroneNetworkId {
        self.0
    }
}
