//! The per-tick **reconcile**: read a post-tick snapshot of the endpoint
//! storages, schedule the `Immediate`-lane item moves, and **settle the ledger
//! at apply** against each op's `OpResult` (design §4 / §4.1).
//!
//! This is the subsystem's out-of-band write path. [`DimensionalStorage::plan`]
//! produces [`ReconcilePlan`]s the server bridge schedules through the public
//! mutation API (`StoragePull` for pushers, `StoragePushStacks` for pullers);
//! [`DimensionalStorage::settle`] resolves each when the matching
//! `AppliedSegmentMutation` returns one tick later. The crate never schedules or
//! applies anything itself — `factory-core` / `factory-server` own that — so it
//! stays a thin `factory-core`-only consumer.

use crate::{DimensionalStorage, Endpoint, EndpointRole};
use factory_core::logistics::{MultiStack, SlotFilter, Stack};
use factory_core::world::mutation::{OpResult, StorageIdRef};
use factory_core::world::{SegmentOp, Universe};
use factory_types::{
    ItemType, ScheduledMutationHandle, SegmentId, StorageGeneration, StorageRef, WorldId,
};

/// What the server bridge feeds back to [`DimensionalStorage::settle`] to resolve
/// a scheduled reconcile op at apply. Round-tripped **opaquely** through the
/// bridge (recorded at schedule, returned at settle) — the bridge never inspects
/// it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReconcileIntent {
    /// A pusher `StoragePull`: credit the bucket by the amount actually pulled.
    Deposit { item: ItemType },
    /// A puller `StoragePushStacks` of `reserved` items: at settle the committed
    /// debit is `reserved − leftover` and the whole reservation is released.
    Withdraw { item: ItemType, reserved: u64 },
}

/// One planned reconcile op plus the [`ReconcileIntent`] the bridge round-trips
/// back at settle. The bridge schedules `op` server-origin on the `Immediate`
/// lane (`delay = 0`) against `(world, segment)`.
#[derive(Debug, Clone)]
pub struct ReconcilePlan {
    /// The world owning `segment` (for `schedule_server_mutation`).
    pub world: WorldId,
    /// The segment owning the endpoint storage.
    pub segment: SegmentId,
    /// The `Immediate`-lane op to schedule (a `StoragePull` or `StoragePushStacks`).
    pub op: SegmentOp,
    /// The intent to record against the resulting handle (settle-at-apply).
    pub intent: ReconcileIntent,
}

impl DimensionalStorage {
    /// Plan this tick's reconcile against the post-tick `universe` snapshot.
    ///
    /// For each registered endpoint, in deterministic [`StorageRef`] order:
    /// - **pusher** (deposit): if its bucket is under cap (soft-cap admission),
    ///   schedule a `StoragePull` of up to one stack out of the pusher storage.
    ///   The bucket is credited only at settle, from the actual pulled amount.
    /// - **puller** (withdraw): tentatively **reserve** `min(headroom, available)`
    ///   of the bucket (so a later puller / player can't re-spend it) and schedule
    ///   a `StoragePushStacks` of that many items into the puller storage.
    ///
    /// Returns the plans; the server bridge schedules each, calling
    /// [`record_pending`](Self::record_pending) on success or
    /// [`release_intent`](Self::release_intent) if scheduling fails (so a
    /// reservation never leaks).
    pub fn plan(&mut self, universe: &Universe) -> Vec<ReconcilePlan> {
        // Snapshot the registry first so the loop can mutate `self.pool`
        // (reservations) and prune stale entries without aliasing the registry
        // borrow.
        let endpoints: Vec<(StorageRef, Endpoint)> =
            self.registry.iter().map(|(&s, &e)| (s, e)).collect();

        let mut plans = Vec::new();
        // Registrations whose storage is gone / slot-reused — dropped after the
        // loop to bound the registry and to never operate on a reused slot's new
        // occupant (slot-reuse ABA defense; see `register_endpoint`).
        let mut stale: Vec<StorageRef> = Vec::new();
        for (storage, endpoint) in endpoints {
            let (role, item, stamp) = (endpoint.role, endpoint.item, endpoint.generation);
            let Some(world) = universe.world_for_segment(storage.segment) else {
                stale.push(storage); // segment (hence the endpoint) gone
                continue;
            };
            // Slot-reuse ABA defense: the live generation must equal the stamp
            // captured at registration. A mismatch (storage removed — gone, or
            // its `StorageId` slot reused by a new storage) means a stale
            // registration the embedder never unregistered; drop it and skip
            // rather than operating on the reused slot's new occupant.
            if universe.storage_generation(storage) != Some(stamp) {
                stale.push(storage);
                continue;
            }
            let storage_ref =
                StorageIdRef::existing(storage.local, StorageGeneration::from_raw(stamp));
            match role {
                EndpointRole::Push => {
                    // Soft-cap admission: skip if the bucket is already at/over cap.
                    if self
                        .pool
                        .cap(item)
                        .is_some_and(|c| self.pool.balance(item) >= c)
                    {
                        continue;
                    }
                    // Nothing to pull — skip rather than scheduling a no-op
                    // `StoragePull` that would broadcast an empty op to every
                    // client each tick.
                    if universe
                        .storage_item_count_by_type(storage, item)
                        .unwrap_or(0)
                        == 0
                    {
                        continue;
                    }
                    let Some(stack_size) = endpoint_stack_size(universe, storage, item) else {
                        continue;
                    };
                    if stack_size == 0 {
                        continue;
                    }
                    plans.push(ReconcilePlan {
                        world,
                        segment: storage.segment,
                        op: SegmentOp::StoragePull {
                            storage: storage_ref,
                            max_stacks: 1,
                            stack_size,
                        },
                        intent: ReconcileIntent::Deposit { item },
                    });
                }
                EndpointRole::Pull => {
                    let headroom = puller_headroom(universe, storage, item);
                    // One push stack carries at most `u16::MAX` items.
                    let want = headroom.min(self.pool.available(item)).min(u16::MAX as u64);
                    if want == 0 {
                        continue;
                    }
                    let reserved = self.pool.reserve(item, want);
                    if reserved == 0 {
                        continue;
                    }
                    plans.push(ReconcilePlan {
                        world,
                        segment: storage.segment,
                        op: SegmentOp::StoragePushStacks {
                            storage: storage_ref,
                            stacks: vec![Stack::new(item, reserved as u16)],
                        },
                        intent: ReconcileIntent::Withdraw { item, reserved },
                    });
                }
            }
        }
        // Drop stale registrations (gone / slot-reused storage). Bounded: at
        // most one entry per registered endpoint, and only entries whose storage
        // no longer matches their registration are removed.
        for s in stale {
            self.registry.remove(&s);
        }
        plans
    }

    /// Record a scheduled reconcile op's handle → intent so its result settles at
    /// apply. Called by the bridge after a successful `schedule_server_mutation`.
    pub fn record_pending(&mut self, handle: ScheduledMutationHandle, intent: ReconcileIntent) {
        self.pending.insert(handle, intent);
    }

    /// Undo an intent whose op **failed to schedule** (so a withdraw reservation
    /// isn't leaked). A `Deposit` has no plan-time state, so this is a no-op for
    /// it; a `Withdraw` releases its reservation in full.
    pub fn release_intent(&mut self, intent: ReconcileIntent) {
        if let ReconcileIntent::Withdraw { item, reserved } = intent {
            self.pool.release_reservation(item, reserved);
        }
    }

    /// Settle (at apply) the reconcile op identified by `handle` against its
    /// `OpResult`. Returns `false` (no-op) if `handle` isn't one of ours.
    ///
    /// - **Deposit**: credit the bucket by the amount the `StoragePull` actually
    ///   removed from the pusher (0 if the op didn't apply).
    /// - **Withdraw**: the `StoragePushStacks` `leftover` (what didn't fit) is
    ///   released back; the committed debit is `reserved − leftover`. If the op
    ///   didn't apply (no result), the whole reservation is released (`leftover =
    ///   reserved`). Settlement is total — every reservation resolves exactly once.
    pub fn settle(&mut self, handle: ScheduledMutationHandle, result: Option<&OpResult>) -> bool {
        let Some(intent) = self.pending.remove(&handle) else {
            return false;
        };
        match intent {
            ReconcileIntent::Deposit { item } => {
                let pulled = match result {
                    Some(OpResult::StoragePull(stacks)) => total_pulled(stacks),
                    _ => 0,
                };
                self.pool.credit(item, pulled);
            }
            ReconcileIntent::Withdraw { item, reserved } => {
                let leftover = match result {
                    Some(OpResult::StoragePushStacks(stacks)) => total_items(stacks),
                    _ => reserved, // didn't apply → nothing pushed → full release
                };
                self.pool.settle_withdraw(item, reserved, leftover);
            }
        }
        true
    }

    /// How many reconcile ops are scheduled but not yet settled (test/diagnostic).
    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }

    /// Release every still-pending reconcile intent — the **orphan reconcile**
    /// the server bridge runs each tick *after* settling this tick's applied
    /// results and *before* planning the next. At that point every remaining
    /// `pending` handle was scheduled last tick but did **not** appear in this
    /// tick's `applied`: its op failed at apply (e.g. the endpoint segment was
    /// removed in the `T→T+1` window), was cancelled, or was otherwise dropped —
    /// an orphan that will never settle. Releasing it keeps settlement **total**
    /// (§4.1): a `Withdraw` releases its reservation (the items stay in the pool,
    /// the puller never received them); a `Deposit` is a no-op. Returns how many
    /// were released — a steady-state tick (all ops applied) releases `0`.
    ///
    /// Without this, removing a continuously-active puller (which has a
    /// `StoragePushStacks` in flight nearly every tick) would strand its
    /// reservation — permanently shrinking that item's `available` balance — and
    /// leak the `pending` entry. This is the running-server analog of the
    /// from-disk orphan release in [`from_save_bytes`](Self::from_save_bytes).
    pub fn release_stale_pending(&mut self) -> usize {
        let n = self.pending.len();
        let pool = &mut self.pool;
        for (_handle, intent) in self.pending.drain() {
            if let ReconcileIntent::Withdraw { item, reserved } = intent {
                pool.release_reservation(item, reserved);
            }
        }
        n
    }
}

/// Total items represented by a `StoragePull` result (`item_count × multiplicity`
/// summed across the multi-stacks).
fn total_pulled(stacks: &[MultiStack]) -> u64 {
    stacks
        .iter()
        .map(|s| s.item_count as u64 * s.multiplicity as u64)
        .sum()
}

/// Total items across a list of plain stacks (a `StoragePushStacks` leftover).
fn total_items(stacks: &[Stack]) -> u64 {
    stacks.iter().map(|s| s.item_count as u64).sum()
}

/// The single-stack capacity for `item` in `storage` (the `StoragePull` chunk /
/// the per-slot limit), from the storage's slot-limit config. `None` if the
/// storage or its config is missing.
fn endpoint_stack_size(universe: &Universe, storage: StorageRef, item: ItemType) -> Option<u16> {
    let info = universe.storage_info(storage)?;
    let config = universe.slot_limit_config(info.slot_limit_config_id)?;
    Some(config.get(item))
}

/// How many more of `item` the puller storage can accept right now: summed over
/// every slot whose filter accepts `item`, `stack_limit − current_count`.
fn puller_headroom(universe: &Universe, storage: StorageRef, item: ItemType) -> u64 {
    let Some(info) = universe.storage_info(storage) else {
        return 0;
    };
    let Some(config) = universe.slot_limit_config(info.slot_limit_config_id) else {
        return 0;
    };
    let stack_limit = config.get(item) as u64;
    let mut headroom = 0u64;
    for (i, slot) in info.slots.iter().enumerate() {
        let filter = info
            .slot_filters
            .get(&(i as u32))
            .copied()
            .unwrap_or(SlotFilter::Any);
        if !filter.accepts(item) {
            continue;
        }
        match slot {
            Some(stack) if stack.item_type == item => {
                headroom += stack_limit.saturating_sub(stack.item_count as u64);
            }
            None => headroom += stack_limit,
            Some(_) => {} // slot holds a different item — no room for `item`
        }
    }
    headroom
}

#[cfg(test)]
mod tests {
    use super::*;

    fn handle(n: u64) -> ScheduledMutationHandle {
        ScheduledMutationHandle(n)
    }

    const IRON: ItemType = 1;

    #[test]
    fn settle_deposit_credits_actual_pulled() {
        let mut ds = DimensionalStorage::new();
        ds.record_pending(handle(1), ReconcileIntent::Deposit { item: IRON });
        // One multi-stack of 5 items × multiplicity 2 = 10 pulled.
        let pulled = vec![MultiStack::with_multiplicity(IRON, 5, 2)];
        assert!(ds.settle(handle(1), Some(&OpResult::StoragePull(pulled))));
        assert_eq!(ds.balance(IRON), 10);
        assert_eq!(ds.pending_count(), 0);
    }

    #[test]
    fn settle_deposit_no_result_credits_zero() {
        let mut ds = DimensionalStorage::new();
        ds.record_pending(handle(1), ReconcileIntent::Deposit { item: IRON });
        assert!(ds.settle(handle(1), None));
        assert_eq!(ds.balance(IRON), 0);
        assert_eq!(ds.pending_count(), 0);
    }

    #[test]
    fn settle_withdraw_commits_reserved_minus_leftover() {
        let mut ds = DimensionalStorage::new();
        ds.pool_mut().credit(IRON, 100);
        assert_eq!(ds.pool_mut().reserve(IRON, 40), 40);
        ds.record_pending(
            handle(7),
            ReconcileIntent::Withdraw {
                item: IRON,
                reserved: 40,
            },
        );
        // 12 didn't fit → committed debit = 40 − 12 = 28.
        let leftover = vec![Stack::new(IRON, 12)];
        assert!(ds.settle(handle(7), Some(&OpResult::StoragePushStacks(leftover))));
        assert_eq!(ds.balance(IRON), 72);
        assert_eq!(ds.available(IRON), 72);
    }

    #[test]
    fn settle_withdraw_no_result_releases_full() {
        let mut ds = DimensionalStorage::new();
        ds.pool_mut().credit(IRON, 50);
        ds.pool_mut().reserve(IRON, 30);
        ds.record_pending(
            handle(2),
            ReconcileIntent::Withdraw {
                item: IRON,
                reserved: 30,
            },
        );
        assert!(ds.settle(handle(2), None)); // op didn't apply
        assert_eq!(ds.balance(IRON), 50, "no items left the pool");
        assert_eq!(ds.available(IRON), 50, "reservation released");
    }

    #[test]
    fn settle_unknown_handle_is_noop() {
        let mut ds = DimensionalStorage::new();
        assert!(!ds.settle(handle(99), None));
    }

    #[test]
    fn release_stale_pending_releases_orphans() {
        // Orphan reconcile: handles that never settle (their op failed / was
        // dropped at apply) are released — a withdraw returns its reservation,
        // a deposit is a no-op; the pool keeps all its items.
        let mut ds = DimensionalStorage::new();
        ds.pool_mut().credit(IRON, 100);
        assert_eq!(ds.pool_mut().reserve(IRON, 40), 40);
        ds.record_pending(
            handle(1),
            ReconcileIntent::Withdraw {
                item: IRON,
                reserved: 40,
            },
        );
        ds.record_pending(handle(2), ReconcileIntent::Deposit { item: IRON });
        assert_eq!(ds.available(IRON), 60);
        assert_eq!(ds.pending_count(), 2);

        assert_eq!(ds.release_stale_pending(), 2);
        assert_eq!(ds.pending_count(), 0);
        assert_eq!(ds.balance(IRON), 100, "no items left the pool");
        assert_eq!(ds.available(IRON), 100, "reservation released");
    }

    #[test]
    fn release_stale_pending_empty_is_noop() {
        let mut ds = DimensionalStorage::new();
        assert_eq!(ds.release_stale_pending(), 0);
    }

    #[test]
    fn release_intent_undoes_only_withdraw_reservation() {
        let mut ds = DimensionalStorage::new();
        ds.pool_mut().credit(IRON, 50);
        ds.pool_mut().reserve(IRON, 20);
        assert_eq!(ds.available(IRON), 30);
        ds.release_intent(ReconcileIntent::Withdraw {
            item: IRON,
            reserved: 20,
        });
        assert_eq!(ds.available(IRON), 50);
        // Deposit release is a no-op.
        ds.release_intent(ReconcileIntent::Deposit { item: IRON });
        assert_eq!(ds.balance(IRON), 50);
    }
}
