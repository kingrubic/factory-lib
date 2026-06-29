//! `factory-dimensional-storage` — the out-of-band **dimensional-storage**
//! subsystem (GH [#198]): a player-facing, universe-wide shared item pool that
//! players and in-sim machines deposit into and withdraw from.
//!
//! It is the first lib-resident **out-of-band addon** (design
//! [`dimensional-storage.md`] / [`out-of-band-consumers.md`]): it runs *beside*
//! the core tick, reads a post-tick snapshot, and writes item movement back
//! through the **public mutation API** (the `Immediate`-lane `StoragePull` /
//! `StoragePushStacks` ops) — it is **not** an in-band
//! `factory_drone::composition::Addon` and never enters `CompositionDriver`.
//! Layered strictly on top of `factory-core` (no `factory-composition` /
//! `factory-drone` edge).
//!
//! This crate owns:
//!
//! - the [`DimensionalPool`] ledger — per-item-type bucket balances, soft caps,
//!   and tentative withdraw reservations (server-authoritative **advisory**
//!   state, off the lockstep wire);
//! - the **endpoint registry** ([`Endpoint`] / [`EndpointRole`]) — which
//!   capacity-1 core storages are dimensional pushers/pullers, and for which
//!   item type.
//!
//! The per-tick **reconcile** (read the snapshot → schedule the `Immediate`
//! ops → settle the ledger at apply against each `OpResult`) is driven by a
//! server bridge in `factory-server` (D2b); the determinism-critical contract
//! is **settle-at-apply** (§4.1) so the committed ledger is always
//! storage-consistent. Replication + persistence + the client mirror are D3.
//!
//! [#198]: https://github.com/richkcho/factory-lib/issues/198
//! [`dimensional-storage.md`]: https://github.com/richkcho/factory-lib/blob/main/docs/claude/dimensional-storage.md
//! [`out-of-band-consumers.md`]: https://github.com/richkcho/factory-lib/blob/main/docs/claude/out-of-band-consumers.md

#![forbid(unsafe_code)]

mod mirror;
mod pool;
mod reconcile;
mod save;
mod wire;

pub use mirror::DimensionalPoolMirror;
pub use pool::DimensionalPool;
pub use reconcile::{ReconcileIntent, ReconcilePlan};
pub use save::{DIMENSIONAL_SAVE_VERSION, DimensionalSaveError};
pub use wire::{DIMENSIONAL_WIRE_VERSION, DimensionalWireError};

use factory_types::{ItemType, ScheduledMutationHandle, StorageRef};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use std::collections::{BTreeMap, HashMap};

/// The advisory-broadcast cadence (in ticks): the dirty `{buckets, caps}`
/// delta is flushed to clients every `DIMENSIONAL_BROADCAST_INTERVAL` ticks
/// (a **periodic delta**; design §5.1).
///
/// `10` ticks (~0.3 s at 32 TPS) — aligned to the drone subsystem's
/// `CAPACITY_BROADCAST_INTERVAL` (the closest existing low-rate advisory
/// cadence; tied to a system-wide threshold rather than a magic number). The
/// pool is player-facing advisory data with no `predict_*` optimistic path in
/// D3, so this trades a little wire rate for snappy feedback on the acting
/// player's own deposits/withdraws.
pub const DIMENSIONAL_BROADCAST_INTERVAL: u32 = 10;

/// Whether a dimensional endpoint **feeds** the pool (a pusher) or is **fed by**
/// it (a puller). See design §3.3.
///
/// `rkyv`-archivable: the endpoint registry is part of the crate's server-only
/// save artifact (§5; it is *persisted* even though it is never replicated).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub enum EndpointRole {
    /// A **pusher**: belts feed this capacity-1 storage; the reconcile withdraws
    /// from it (`SegmentOp::StoragePull`) → credits the bucket.
    Push,
    /// A **puller**: the reconcile fills this capacity-1 storage from the bucket
    /// (`SegmentOp::StoragePushStacks`); belts draw out of it.
    Pull,
}

/// A registered dimensional endpoint: a capacity-1 core `Storage` locked to one
/// item type (via the D0 `SlotFilter::Typed`) plus its pool [`EndpointRole`].
///
/// The slot filter gives clients the item-lock for free (it is core storage
/// state, replicated on the lockstep wire); this registry adds the
/// dimensional-specific role (a locked chest and a dimensional endpoint look
/// identical at the slot level). The registry is **server-only** (persisted,
/// not replicated — §3.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct Endpoint {
    /// The single item type this endpoint pushes or pulls.
    pub item: ItemType,
    /// Push (deposit into the pool) or pull (withdraw from the pool).
    pub role: EndpointRole,
    /// The endpoint storage's generation at registration (raw, from
    /// `Universe::storage_generation`). The reconcile validates the **live**
    /// generation against this stamp and drops the registration on a mismatch,
    /// so a stale entry (the embedder removed the endpoint without
    /// unregistering) can never alias a **reused** `StorageId` slot's new
    /// occupant (slot-reuse ABA). See [`DimensionalStorage::register_endpoint`].
    pub generation: u16,
}

/// The server-authoritative dimensional-storage subsystem: the [`DimensionalPool`]
/// ledger plus the endpoint registry.
///
/// Owned by `factory-server::DedicatedServer` and driven once per tick by the
/// D2b reconcile bridge. **Server-only** (advisory; clients receive a
/// replicated mirror in D3 and never run the reconcile). A default-constructed
/// instance with no registered endpoints is inert — the reconcile is a no-op —
/// so composing it into a server that doesn't use dimensional storage costs
/// nothing.
#[derive(Debug, Default)]
pub struct DimensionalStorage {
    pool: DimensionalPool,
    /// `storage → {item, role}`. `BTreeMap` for deterministic iteration so the
    /// per-tick reconcile pass (and its withdraw-reservation order) is stable.
    registry: BTreeMap<StorageRef, Endpoint>,
    /// Handle → intent for reconcile ops scheduled but not yet settled at apply
    /// (settle-at-apply, §4.1). The server bridge records each scheduled op here
    /// and drains it when the matching `AppliedSegmentMutation` arrives one tick
    /// later. By-handle lookup only (never iterated for sim effect), so a
    /// `HashMap` is fine — mirrors the construction subsystem's `ghost_add_handles`.
    pending: HashMap<ScheduledMutationHandle, ReconcileIntent>,
}

impl DimensionalStorage {
    /// A new, empty subsystem — no pool balances, no caps, no endpoints.
    pub fn new() -> Self {
        Self::default()
    }

    // =========================================================================
    // Pool access
    // =========================================================================

    /// The pool ledger (read).
    pub fn pool(&self) -> &DimensionalPool {
        &self.pool
    }

    /// The pool ledger (mutable) — the reconcile bridge settles through this.
    pub fn pool_mut(&mut self) -> &mut DimensionalPool {
        &mut self.pool
    }

    // =========================================================================
    // Endpoint registry
    // =========================================================================

    /// Register a capacity-1 endpoint storage as a dimensional pusher/puller for
    /// `item`, stamping its current `generation` (the embedder passes
    /// `Universe::storage_generation(storage)`). Overwrites any prior
    /// registration for the same storage (e.g. a role/item retype). The caller
    /// is responsible for having locked the storage's slot to `item` via the
    /// core `SlotFilter::Typed`.
    ///
    /// The generation stamp is the **slot-reuse ABA defense**: the embedder owns
    /// endpoint identity and should unregister on removal, but if it removes the
    /// endpoint *without* unregistering and the `StorageId` slot is later reused,
    /// the reconcile sees the live generation differ from this stamp and drops
    /// the stale registration rather than operating on the new (unrelated)
    /// storage. (A wrong stamp simply makes the endpoint inert — fail-safe.)
    pub fn register_endpoint(
        &mut self,
        storage: StorageRef,
        item: ItemType,
        role: EndpointRole,
        generation: u16,
    ) {
        self.registry.insert(
            storage,
            Endpoint {
                item,
                role,
                generation,
            },
        );
    }

    /// Drop an endpoint registration (e.g. the machine was removed). Returns the
    /// removed [`Endpoint`], if any.
    pub fn unregister_endpoint(&mut self, storage: StorageRef) -> Option<Endpoint> {
        self.registry.remove(&storage)
    }

    /// The endpoint registered for `storage`, if any.
    pub fn endpoint(&self, storage: StorageRef) -> Option<Endpoint> {
        self.registry.get(&storage).copied()
    }

    /// Iterate registered endpoints in deterministic ([`StorageRef`]) order —
    /// the order the reconcile pass visits them.
    pub fn endpoints(&self) -> impl Iterator<Item = (StorageRef, Endpoint)> + '_ {
        self.registry.iter().map(|(&s, &e)| (s, e))
    }

    /// How many endpoints are registered.
    pub fn endpoint_count(&self) -> usize {
        self.registry.len()
    }

    // =========================================================================
    // Caps (delegated) — crate-owned advisory, raised by the embedder's
    // tech-tree logic (design §3.2). Not a `UniverseOp`.
    // =========================================================================

    /// Set (or raise/lower) the soft cap for `item`.
    pub fn set_cap(&mut self, item: ItemType, cap: u64) {
        self.pool.set_cap(item, cap);
    }

    /// Remove the cap on `item` (back to unlimited).
    pub fn clear_cap(&mut self, item: ItemType) {
        self.pool.clear_cap(item);
    }

    /// The soft cap for `item`, or `None` if unlimited.
    pub fn cap(&self, item: ItemType) -> Option<u64> {
        self.pool.cap(item)
    }

    // =========================================================================
    // Player intents (delegated; §4.3) — instantaneous, exact ledger moves the
    // embedder calls after validating the player's hand. No segment op.
    // =========================================================================

    /// Deposit up to `qty` of `item` from a player's hand (clamped to cap).
    /// Returns the accepted amount so the embedder can settle the hand.
    pub fn deposit(&mut self, item: ItemType, qty: u64) -> u64 {
        self.pool.deposit(item, qty)
    }

    /// Withdraw up to `qty` of `item` into a player's hand (clamped to the
    /// available balance). Returns the accepted amount.
    pub fn withdraw(&mut self, item: ItemType, qty: u64) -> u64 {
        self.pool.withdraw(item, qty)
    }

    // =========================================================================
    // Reads (delegated)
    // =========================================================================

    /// The committed balance of `item`.
    pub fn balance(&self, item: ItemType) -> u64 {
        self.pool.balance(item)
    }

    /// The available balance of `item` (committed − outstanding reservations).
    pub fn available(&self, item: ItemType) -> u64 {
        self.pool.available(item)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_types::{SegmentId, StorageId};

    const IRON: ItemType = 1;

    fn store(seg: u16, id: u16) -> StorageRef {
        StorageRef::new(SegmentId::new(seg, 0), StorageId::new(id))
    }

    #[test]
    fn register_and_look_up_endpoint() {
        let mut ds = DimensionalStorage::new();
        let pusher = store(0, 0);
        let puller = store(0, 1);
        ds.register_endpoint(pusher, IRON, EndpointRole::Push, 0);
        ds.register_endpoint(puller, IRON, EndpointRole::Pull, 0);
        assert_eq!(ds.endpoint_count(), 2);
        assert_eq!(
            ds.endpoint(pusher),
            Some(Endpoint {
                item: IRON,
                role: EndpointRole::Push,
                generation: 0,
            })
        );
        assert_eq!(
            ds.endpoint(puller),
            Some(Endpoint {
                item: IRON,
                role: EndpointRole::Pull,
                generation: 0,
            })
        );
        assert_eq!(ds.endpoint(store(0, 2)), None);
    }

    #[test]
    fn register_overwrites_same_storage() {
        let mut ds = DimensionalStorage::new();
        let s = store(0, 0);
        ds.register_endpoint(s, IRON, EndpointRole::Push, 0);
        ds.register_endpoint(s, 9, EndpointRole::Pull, 0); // retype
        assert_eq!(ds.endpoint_count(), 1);
        assert_eq!(
            ds.endpoint(s),
            Some(Endpoint {
                item: 9,
                role: EndpointRole::Pull,
                generation: 0,
            })
        );
    }

    #[test]
    fn unregister_removes_and_returns() {
        let mut ds = DimensionalStorage::new();
        let s = store(3, 7);
        ds.register_endpoint(s, IRON, EndpointRole::Push, 0);
        assert_eq!(
            ds.unregister_endpoint(s),
            Some(Endpoint {
                item: IRON,
                role: EndpointRole::Push,
                generation: 0,
            })
        );
        assert_eq!(ds.endpoint_count(), 0);
        assert_eq!(ds.unregister_endpoint(s), None);
    }

    #[test]
    fn endpoints_iterate_in_deterministic_storage_order() {
        let mut ds = DimensionalStorage::new();
        // Insert out of order; BTreeMap yields sorted (segment, local).
        ds.register_endpoint(store(1, 0), IRON, EndpointRole::Pull, 0);
        ds.register_endpoint(store(0, 5), IRON, EndpointRole::Push, 0);
        ds.register_endpoint(store(0, 1), IRON, EndpointRole::Push, 0);
        let order: Vec<StorageRef> = ds.endpoints().map(|(s, _)| s).collect();
        assert_eq!(order, vec![store(0, 1), store(0, 5), store(1, 0)]);
    }

    #[test]
    fn player_api_delegates_to_pool() {
        let mut ds = DimensionalStorage::new();
        ds.set_cap(IRON, 100);
        assert_eq!(ds.cap(IRON), Some(100));
        assert_eq!(ds.deposit(IRON, 40), 40);
        assert_eq!(ds.balance(IRON), 40);
        assert_eq!(ds.available(IRON), 40);
        assert_eq!(ds.withdraw(IRON, 25), 25);
        assert_eq!(ds.balance(IRON), 15);
        // Cap clamps the player deposit path.
        assert_eq!(ds.deposit(IRON, 1_000), 85);
        assert_eq!(ds.balance(IRON), 100);
    }
}
