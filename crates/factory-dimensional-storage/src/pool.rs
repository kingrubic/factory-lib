//! The dimensional pool ledger: per-item-type bucket balances, per-item soft
//! caps, and outstanding withdraw reservations.
//!
//! Server-authoritative **advisory** state — it rides no lockstep wire (design
//! [`dimensional-storage.md`] §3.1/§6). The reconcile (D2b) settles it **at
//! apply** against each op's `OpResult`, never at schedule (§4.1, the
//! determinism-review BLOCKING fix): a deposit credits exactly what left the
//! pusher, and a withdraw holds only a *tentative reservation* until its push
//! applies. The committed balance is therefore always storage-consistent.
//!
//! [`dimensional-storage.md`]: https://github.com/richkcho/factory-lib/blob/main/docs/claude/dimensional-storage.md

use factory_types::ItemType;
use std::collections::{BTreeMap, BTreeSet};

/// The per-item-type bucket ledger + soft caps + tentative withdraw
/// reservations.
///
/// `BTreeMap` (not `DenseMap`): `ItemType` is a bare `u16` with no `DenseId`,
/// so a dense map would be 64K-wide and sparse. Buckets are allocated lazily on
/// first credit/deposit and the item space is unbounded (no bucket-count cap).
/// All three maps stay sparse — a missing key reads as `0`/unlimited.
///
/// Invariant: `balance(item) >= reserved(item)` for every item — a reservation
/// is only ever taken against [`available`](Self::available) (= balance −
/// reserved), and is released in full at settle. So [`available`](Self::available)
/// never underflows.
#[derive(Debug, Default, Clone)]
pub struct DimensionalPool {
    /// Committed balance per item type, allocated lazily on first credit/deposit.
    buckets: BTreeMap<ItemType, u64>,
    /// Per-item soft cap (tech-upgradable); absent ⇒ unlimited.
    caps: BTreeMap<ItemType, u64>,
    /// Outstanding tentative withdraw reservations per item type, kept sparse
    /// (a zero reservation has no entry). `available = balance − reserved`.
    reservations: BTreeMap<ItemType, u64>,
    /// Items whose **balance** changed since the last advisory flush (D3) —
    /// drained by [`take_dirty`](Self::take_dirty) into the periodic
    /// `{buckets, caps}` broadcast delta. **Not** serialized (transient runtime
    /// state; reconnecting clients receive a full snapshot, §5). Reservations
    /// never mark dirty — they are server-only and never replicated, so only
    /// committed balance changes ride the wire.
    dirty_buckets: BTreeSet<ItemType>,
    /// Items whose **cap** changed since the last advisory flush (D3). Tracked
    /// separately from [`dirty_buckets`](Self::dirty_buckets) so the (almost
    /// always empty) cap delta isn't dragged along by every bucket change.
    dirty_caps: BTreeSet<ItemType>,
}

impl DimensionalPool {
    /// A new, empty pool — no buckets, no caps (everything unlimited), no
    /// reservations.
    pub fn new() -> Self {
        Self::default()
    }

    // =========================================================================
    // Reads
    // =========================================================================

    /// The committed balance of `item` (0 if the bucket was never allocated).
    pub fn balance(&self, item: ItemType) -> u64 {
        self.buckets.get(&item).copied().unwrap_or(0)
    }

    /// The outstanding tentative withdraw reservation against `item`.
    pub fn reserved(&self, item: ItemType) -> u64 {
        self.reservations.get(&item).copied().unwrap_or(0)
    }

    /// Balance minus outstanding reservations — what a *new* withdraw (a puller
    /// in this reconcile pass, or a player intent) may still claim. Never below
    /// zero (the pool invariant).
    pub fn available(&self, item: ItemType) -> u64 {
        self.balance(item).saturating_sub(self.reserved(item))
    }

    /// The soft cap for `item`, or `None` if unlimited.
    pub fn cap(&self, item: ItemType) -> Option<u64> {
        self.caps.get(&item).copied()
    }

    /// Headroom under the cap for the **player-deposit** path: `cap − balance`,
    /// saturating, or `u64::MAX` if unlimited. The reconcile *pusher* path is
    /// soft-cap and ignores this (see [`credit`](Self::credit)).
    fn cap_headroom(&self, item: ItemType) -> u64 {
        match self.cap(item) {
            Some(c) => c.saturating_sub(self.balance(item)),
            None => u64::MAX,
        }
    }

    // =========================================================================
    // Caps — crate-owned advisory (raised by the embedder's tech-tree logic);
    // not a `UniverseOp` (design §3.2). They only gate the server reconcile +
    // the player-deposit path; clients never enforce caps (they never reconcile).
    // =========================================================================

    /// Set (or raise/lower) the soft cap for `item`. Marks the cap dirty for
    /// the next advisory flush only if the value actually changed.
    pub fn set_cap(&mut self, item: ItemType, cap: u64) {
        if self.caps.insert(item, cap) != Some(cap) {
            self.dirty_caps.insert(item);
        }
    }

    /// Remove the cap on `item` (back to unlimited). Marks the cap dirty only if
    /// a cap was actually present.
    pub fn clear_cap(&mut self, item: ItemType) {
        if self.caps.remove(&item).is_some() {
            self.dirty_caps.insert(item);
        }
    }

    // =========================================================================
    // Player intents (§4.3) — instantaneous, exact ledger moves. No segment op
    // and no sim involvement; the hand is the embedder's ledger across our
    // boundary (the library never models player inventory).
    // =========================================================================

    /// Deposit up to `qty` of `item`, clamped to the cap headroom. The direct
    /// player path is **exact** (clamped to cap) — unlike the multi-pusher
    /// soft-cap reconcile, a single synchronous deposit can't overshoot.
    /// Returns the accepted amount (so the embedder can settle the hand).
    pub fn deposit(&mut self, item: ItemType, qty: u64) -> u64 {
        let accepted = qty.min(self.cap_headroom(item));
        self.credit(item, accepted);
        accepted
    }

    /// Withdraw up to `qty` of `item`, clamped to the **available** balance
    /// (balance − outstanding reservations, so it can't re-spend what a pending
    /// puller already reserved this pass). Returns the accepted amount.
    pub fn withdraw(&mut self, item: ItemType, qty: u64) -> u64 {
        let accepted = qty.min(self.available(item));
        self.debit(item, accepted);
        accepted
    }

    // =========================================================================
    // Reconcile settle arithmetic (driven by the D2b server bridge at apply).
    // Pub because the bridge lives in `factory-server` (cross-crate).
    // =========================================================================

    /// Credit the bucket at apply from a pusher `StoragePull` result (the
    /// deposit settle). **Soft cap — no clamp**: admission was snapshot-tested
    /// at plan time, so bounded overshoot (active pushers × chunk) is accepted
    /// (design §4 step 1 / §4.1). Items enter the pool exactly when, and only
    /// as much as, they left the pusher.
    pub fn credit(&mut self, item: ItemType, amount: u64) {
        if amount > 0 {
            *self.buckets.entry(item).or_insert(0) += amount;
            self.dirty_buckets.insert(item);
        }
    }

    /// Tentatively reserve up to `amount` of `item`'s available balance for a
    /// puller withdraw at **plan** time, so a later puller or player intent in
    /// the same pass can't re-spend it (design §4 step 2 / §4.2). Returns the
    /// amount actually reserved (clamped to available).
    pub fn reserve(&mut self, item: ItemType, amount: u64) -> u64 {
        let r = amount.min(self.available(item));
        if r > 0 {
            *self.reservations.entry(item).or_insert(0) += r;
        }
        r
    }

    /// Release a reservation **in full, without debiting** — the pending op was
    /// dropped, skipped, failed at apply, or orphaned across a save (design
    /// §4.1 total settlement, path (b)). The items stay in the pool.
    pub fn release_reservation(&mut self, item: ItemType, amount: u64) {
        self.unreserve(item, amount);
    }

    /// Settle a withdraw at apply: the committed debit is `reserved − leftover`
    /// (what actually entered the puller, from the `StoragePushStacks`
    /// `OpResult`), and the *whole* `reserved` is released (design §4.1).
    /// `leftover` is clamped to `reserved` defensively (it can never exceed what
    /// we asked to push).
    pub fn settle_withdraw(&mut self, item: ItemType, reserved: u64, leftover: u64) {
        let leftover = leftover.min(reserved);
        self.debit(item, reserved - leftover);
        self.unreserve(item, reserved);
    }

    // =========================================================================
    // Persistence (driven by the crate save module, §5). The three maps are
    // serialized as sorted `(item, value)` vectors; `BTreeMap` iteration is
    // already deterministic, so the save bytes are stable.
    // =========================================================================

    /// The committed buckets as sorted `(item, balance)` pairs (for the save).
    pub(crate) fn bucket_entries(&self) -> Vec<(ItemType, u64)> {
        self.buckets.iter().map(|(&k, &v)| (k, v)).collect()
    }

    /// The soft caps as sorted `(item, cap)` pairs (for the save).
    pub(crate) fn cap_entries(&self) -> Vec<(ItemType, u64)> {
        self.caps.iter().map(|(&k, &v)| (k, v)).collect()
    }

    /// The outstanding reservations as sorted `(item, reserved)` pairs (for the
    /// save). Faithfully serialized even though every reservation is released on
    /// a from-disk restore (§4.1, [`release_all_reservations`](Self::release_all_reservations)).
    pub(crate) fn reservation_entries(&self) -> Vec<(ItemType, u64)> {
        self.reservations.iter().map(|(&k, &v)| (k, v)).collect()
    }

    /// Rebuild a pool from saved `(item, value)` vectors. Zero-valued entries
    /// are dropped to keep the maps sparse (a faithful save never emits them,
    /// but a hand-built or future blob might).
    pub(crate) fn restore(
        buckets: Vec<(ItemType, u64)>,
        caps: Vec<(ItemType, u64)>,
        reservations: Vec<(ItemType, u64)>,
    ) -> Self {
        let collect = |v: Vec<(ItemType, u64)>| -> BTreeMap<ItemType, u64> {
            v.into_iter().filter(|&(_, n)| n != 0).collect()
        };
        Self {
            buckets: collect(buckets),
            // A cap of 0 is meaningful (hard "no deposits"), so caps are *not*
            // zero-filtered like buckets/reservations.
            caps: caps.into_iter().collect(),
            reservations: collect(reservations),
            // Dirty sets are transient runtime state — a fresh restore starts
            // clean (reconnecting clients receive a full snapshot, §5).
            dirty_buckets: BTreeSet::new(),
            dirty_caps: BTreeSet::new(),
        }
    }

    // =========================================================================
    // Advisory replication (D3) — the dirty drain feeding the periodic
    // `{buckets, caps}` broadcast delta. The committed *balance* changes ride
    // the wire; reservations never do (server-only).
    // =========================================================================

    /// Drain the dirty sets — the `(items whose balance changed, items whose
    /// cap changed)` since the last call. The bridge encodes their current
    /// `balance` / `cap` into the advisory delta (absolute values, so the delta
    /// is idempotent and order-independent on the mirror).
    pub(crate) fn take_dirty(&mut self) -> (BTreeSet<ItemType>, BTreeSet<ItemType>) {
        (
            std::mem::take(&mut self.dirty_buckets),
            std::mem::take(&mut self.dirty_caps),
        )
    }

    /// Release **all** outstanding reservations in full, without debiting — the
    /// orphan reconcile a from-disk restore performs (§4.1 path b). A disk save
    /// never carries the pending scheduled ops that would settle these
    /// reservations, so each is an orphan: dropping it leaves the items in the
    /// pool (the puller never received them). Idempotent (no-op when empty).
    pub(crate) fn release_all_reservations(&mut self) {
        self.reservations.clear();
    }

    // =========================================================================
    // Internals
    // =========================================================================

    /// Subtract committed balance. Debug-asserts the bucket can cover it (the
    /// callers — `withdraw`/`settle_withdraw` — only ever debit ≤ available ≤
    /// balance); saturates in release builds.
    fn debit(&mut self, item: ItemType, amount: u64) {
        if amount == 0 {
            return;
        }
        // A non-zero debit always changes the balance (callers only ever debit
        // ≤ available ≤ balance, so the bucket is present and non-zero).
        self.dirty_buckets.insert(item);
        match self.buckets.get_mut(&item) {
            Some(b) => {
                debug_assert!(
                    *b >= amount,
                    "dimensional bucket {item} debit {amount} exceeds balance {b}"
                );
                let remaining = b.saturating_sub(amount);
                *b = remaining;
                // Prune a drained bucket so the map stays sparse (a 0 entry
                // would otherwise linger in `bucket_entries`/saves and ride a
                // redundant `(item, 0)` in the next delta). `unreserve` prunes
                // the same way.
                if remaining == 0 {
                    self.buckets.remove(&item);
                }
            }
            None => debug_assert!(false, "dimensional debit {amount} on absent bucket {item}"),
        }
    }

    /// Reduce the outstanding reservation, pruning the entry to keep the map
    /// sparse. Debug-asserts the reservation can cover it.
    fn unreserve(&mut self, item: ItemType, amount: u64) {
        if amount == 0 {
            return;
        }
        match self.reservations.get_mut(&item) {
            Some(r) => {
                debug_assert!(
                    *r >= amount,
                    "dimensional reservation {item} release {amount} exceeds outstanding {r}"
                );
                let remaining = r.saturating_sub(amount);
                if remaining == 0 {
                    self.reservations.remove(&item);
                } else {
                    *r = remaining;
                }
            }
            None => debug_assert!(
                false,
                "dimensional reservation release {amount} on absent reservation {item}"
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const IRON: ItemType = 1;
    const COPPER: ItemType = 2;

    #[test]
    fn empty_pool_reads_zero_and_unlimited() {
        let p = DimensionalPool::new();
        assert_eq!(p.balance(IRON), 0);
        assert_eq!(p.reserved(IRON), 0);
        assert_eq!(p.available(IRON), 0);
        assert_eq!(p.cap(IRON), None);
    }

    #[test]
    fn credit_allocates_bucket_and_has_no_cap_clamp() {
        let mut p = DimensionalPool::new();
        p.set_cap(IRON, 100);
        // Soft cap: the pusher credit path overshoots the cap (snapshot-admitted).
        p.credit(IRON, 150);
        assert_eq!(p.balance(IRON), 150, "credit is soft-capped — no clamp");
        assert_eq!(p.available(IRON), 150);
    }

    #[test]
    fn player_deposit_clamps_to_cap_headroom() {
        let mut p = DimensionalPool::new();
        p.set_cap(IRON, 100);
        assert_eq!(p.deposit(IRON, 30), 30);
        assert_eq!(p.balance(IRON), 30);
        // Only 70 headroom remains — a 200 deposit accepts 70.
        assert_eq!(p.deposit(IRON, 200), 70);
        assert_eq!(p.balance(IRON), 100);
        // Full — accepts nothing more.
        assert_eq!(p.deposit(IRON, 10), 0);
        assert_eq!(p.balance(IRON), 100);
    }

    #[test]
    fn player_deposit_unlimited_without_cap() {
        let mut p = DimensionalPool::new();
        assert_eq!(p.deposit(IRON, 1_000_000), 1_000_000);
        assert_eq!(p.balance(IRON), 1_000_000);
    }

    #[test]
    fn player_withdraw_clamps_to_available() {
        let mut p = DimensionalPool::new();
        p.credit(IRON, 50);
        assert_eq!(p.withdraw(IRON, 20), 20);
        assert_eq!(p.balance(IRON), 30);
        // Over-withdraw clamps to the remaining balance.
        assert_eq!(p.withdraw(IRON, 100), 30);
        assert_eq!(p.balance(IRON), 0);
        assert_eq!(p.withdraw(IRON, 1), 0);
    }

    #[test]
    fn reserve_decrements_available_not_balance() {
        let mut p = DimensionalPool::new();
        p.credit(IRON, 50);
        let r = p.reserve(IRON, 30);
        assert_eq!(r, 30);
        assert_eq!(
            p.balance(IRON),
            50,
            "reservation does not touch committed balance"
        );
        assert_eq!(p.reserved(IRON), 30);
        assert_eq!(p.available(IRON), 20);
    }

    #[test]
    fn reserve_clamps_to_available_so_two_pullers_cant_double_spend() {
        let mut p = DimensionalPool::new();
        p.credit(IRON, 50);
        // First puller reserves 40; only 10 available remains.
        assert_eq!(p.reserve(IRON, 40), 40);
        // Second puller asks for 40 but can only reserve the remaining 10.
        assert_eq!(p.reserve(IRON, 40), 10);
        assert_eq!(p.reserved(IRON), 50);
        assert_eq!(p.available(IRON), 0);
        // A player intent in the same pass gets nothing.
        assert_eq!(p.withdraw(IRON, 5), 0);
    }

    #[test]
    fn settle_withdraw_commits_reserved_minus_leftover_and_releases() {
        let mut p = DimensionalPool::new();
        p.credit(IRON, 50);
        let r = p.reserve(IRON, 30);
        assert_eq!(r, 30);
        // 8 didn't fit in the puller → committed debit = 30 − 8 = 22.
        p.settle_withdraw(IRON, 30, 8);
        assert_eq!(
            p.balance(IRON),
            28,
            "balance dropped by what entered the puller (22)"
        );
        assert_eq!(p.reserved(IRON), 0, "the whole reservation is released");
        assert_eq!(p.available(IRON), 28);
    }

    #[test]
    fn settle_withdraw_full_fit_debits_everything() {
        let mut p = DimensionalPool::new();
        p.credit(IRON, 50);
        p.reserve(IRON, 30);
        p.settle_withdraw(IRON, 30, 0); // all fit
        assert_eq!(p.balance(IRON), 20);
        assert_eq!(p.reserved(IRON), 0);
    }

    #[test]
    fn settle_withdraw_clamps_leftover_to_reserved() {
        let mut p = DimensionalPool::new();
        p.credit(IRON, 50);
        p.reserve(IRON, 30);
        // A bogus leftover larger than reserved must not credit items: debit 0.
        p.settle_withdraw(IRON, 30, 99);
        assert_eq!(
            p.balance(IRON),
            50,
            "leftover clamped to reserved → debit 0"
        );
        assert_eq!(p.reserved(IRON), 0);
    }

    #[test]
    fn release_reservation_returns_items_without_debit() {
        let mut p = DimensionalPool::new();
        p.credit(IRON, 50);
        p.reserve(IRON, 30);
        // The pending push was dropped/orphaned — full release, no debit.
        p.release_reservation(IRON, 30);
        assert_eq!(p.balance(IRON), 50, "no items left the pool");
        assert_eq!(p.reserved(IRON), 0);
        assert_eq!(p.available(IRON), 50);
    }

    #[test]
    fn reservations_are_per_item_independent() {
        let mut p = DimensionalPool::new();
        p.credit(IRON, 50);
        p.credit(COPPER, 70);
        p.reserve(IRON, 50);
        assert_eq!(p.available(IRON), 0);
        assert_eq!(
            p.available(COPPER),
            70,
            "copper untouched by the iron reservation"
        );
        p.settle_withdraw(IRON, 50, 50); // nothing fit → leftover == reserved → no debit
        assert_eq!(p.balance(IRON), 50);
        assert_eq!(p.reserved(IRON), 0);
    }

    #[test]
    fn conservation_credit_then_settle_is_total() {
        // Total items leaving a pusher and entering a puller is conserved in the
        // ledger: credit N, then reserve+settle commits exactly what fit.
        let mut p = DimensionalPool::new();
        p.credit(IRON, 100); // a pusher deposited 100
        let r = p.reserve(IRON, 40);
        p.settle_withdraw(IRON, r, 15); // 40 asked, 15 didn't fit → 25 delivered
        assert_eq!(p.balance(IRON), 75, "100 − 25 delivered");
        assert_eq!(p.reserved(IRON), 0);
    }
}
