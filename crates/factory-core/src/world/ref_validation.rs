//! Wire-ref validation newtypes and the generic stale-ref error.
//!
//! Infrastructure for the per-entity generation sidecar ABA defense
//! (umbrella #72, prototype #76). Wire-reachable mutation handlers must
//! consume a `Validated*Ref` rather than a raw ref; the `Validated*Ref`
//! can only be constructed by calling a `World::validate_*_ref` method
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
    BeltRef, ConnectionBufferRef, FactoryRef, FluidNetworkRef, RouterRef, StorageRef,
};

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
/// sidecar. Construct via `World::validate_fluid_network_ref`.
///
/// Intentionally **not** `Copy` or `Clone` — callers should not smuggle
/// validated refs across code paths that haven't proven the invariant
/// holds at the point of use.
///
/// Module-private to `world`: exported only so `World::validate_*_ref`
/// can return it, and so wire handlers in `world` can consume it. If a
/// concrete caller outside `world` needs it later, promote to `pub`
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

    pub(crate) fn raw(&self) -> FluidNetworkRef {
        self.0
    }
}

/// Unforgeable wrapper over `StorageRef` proving that a wire request's
/// claimed generation has been checked against the server's per-slot
/// sidecar inside `StorageArrays`. Construct via
/// `World::validate_storage_ref`.
///
/// Intentionally **not** `Copy` or `Clone` — callers should not smuggle
/// validated refs across code paths that haven't proven the invariant
/// holds at the point of use.
///
/// Module-private to `world`: exported only so `World::validate_storage_ref`
/// can return it, and so wire handlers in `world` can consume it. If a
/// concrete caller outside `world` needs it later, promote to `pub` then.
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

    pub(crate) fn raw(&self) -> StorageRef {
        self.0
    }
}

/// Unforgeable wrapper over `ConnectionBufferRef` proving that a wire
/// request's claimed generation has been checked against the server's
/// per-slot sidecar inside `ConnectionBufferArrays`. Construct via
/// `World::validate_connection_buffer_ref`.
///
/// Intentionally **not** `Copy` or `Clone` — callers should not smuggle
/// validated refs across code paths that haven't proven the invariant
/// holds at the point of use.
///
/// Module-private to `world`: exported only so
/// `World::validate_connection_buffer_ref` can return it, and so wire
/// handlers in `world` can consume it. If a concrete caller outside
/// `world` needs it later, promote to `pub` then.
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

    pub(crate) fn raw(&self) -> ConnectionBufferRef {
        self.0
    }
}

/// Unforgeable wrapper over `RouterRef` proving that a wire request's
/// claimed generation has been checked against the server's per-slot
/// sidecar inside `RouterArrays`. Construct via
/// `World::validate_router_ref`.
///
/// Intentionally **not** `Copy` or `Clone` — callers should not smuggle
/// validated refs across code paths that haven't proven the invariant
/// holds at the point of use.
///
/// Module-private to `world`: exported only so
/// `World::validate_router_ref` can return it, and so wire handlers in
/// `world` can consume it. If a concrete caller outside `world` needs it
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

    pub(crate) fn raw(&self) -> RouterRef {
        self.0
    }
}

/// Unforgeable wrapper over `BeltRef` proving that a wire request's
/// claimed generation has been checked against the server's per-slot
/// sidecar inside `BeltSleepArrays`. Construct via
/// `World::validate_belt_ref`.
///
/// Intentionally **not** `Copy` or `Clone` — callers should not smuggle
/// validated refs across code paths that haven't proven the invariant
/// holds at the point of use.
///
/// Module-private to `world`: exported only so
/// `World::validate_belt_ref` can return it, and so wire handlers in
/// `world` can consume it. If a concrete caller outside `world` needs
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

    pub(crate) fn raw(&self) -> BeltRef {
        self.0
    }
}

/// Unforgeable wrapper over `FactoryRef` proving that a wire request's
/// claimed generation has been checked against the server's per-slot
/// sidecar inside `FactoryArrays`. Construct via
/// `World::validate_factory_ref`.
///
/// Intentionally **not** `Copy` or `Clone` — callers should not smuggle
/// validated refs across code paths that haven't proven the invariant
/// holds at the point of use.
///
/// Module-private to `world`: exported only so
/// `World::validate_factory_ref` can return it, and so wire handlers in
/// `world` can consume it. If a concrete caller outside `world` needs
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

    pub(crate) fn raw(&self) -> FactoryRef {
        self.0
    }
}
