//! The thin client-side mirror of the advisory dimensional pool (GH #198 D3b).

use std::collections::BTreeMap;

use factory_types::ItemType;

use crate::wire::{DimensionalMessage, DimensionalWireError, decode};

/// A thin, read-only client mirror of the dimensional pool's advisory
/// `{buckets, caps}` aggregates.
///
/// Composed into `factory-client`'s `NetworkedClient`. It is deliberately
/// **not** the server [`DimensionalStorage`](crate::DimensionalStorage) and
/// **not** an `is_client_mirror` flag on it: the client never reconciles,
/// reserves, holds a registry, or runs the pool ledger — it only displays the
/// universe-wide balances + caps the server broadcasts (design §5).
///
/// Endpoint *identity* (which storages are dimensional, push/pull) is
/// embedder-owned client-side (§3.3); the endpoint *storages* themselves are
/// lockstep-replicated core state, so their contents / fullness / per-slot
/// item-lock come free — this mirror carries only the off-segment-wire
/// aggregates that live nowhere else.
#[derive(Debug, Default, Clone)]
pub struct DimensionalPoolMirror {
    /// Mirrored committed balances (sparse; a 0-balance bucket is dropped).
    buckets: BTreeMap<ItemType, u64>,
    /// Mirrored soft caps (sparse; absent ⇒ unlimited/unknown). A cap of 0 is
    /// meaningful ("no deposits") and is kept.
    caps: BTreeMap<ItemType, u64>,
}

impl DimensionalPoolMirror {
    /// A new, empty mirror (no balances, no caps).
    pub fn new() -> Self {
        Self::default()
    }

    /// The mirrored balance of `item` (0 if unknown / never broadcast).
    pub fn balance(&self, item: ItemType) -> u64 {
        self.buckets.get(&item).copied().unwrap_or(0)
    }

    /// The mirrored soft cap for `item`, or `None` if unlimited / unknown.
    pub fn cap(&self, item: ItemType) -> Option<u64> {
        self.caps.get(&item).copied()
    }

    /// Iterate the mirrored `(item, balance)` pairs in item order — for a UI
    /// listing of the pool contents.
    pub fn balances(&self) -> impl Iterator<Item = (ItemType, u64)> + '_ {
        self.buckets.iter().map(|(&i, &b)| (i, b))
    }

    /// Iterate the mirrored `(item, cap)` pairs in item order.
    pub fn caps(&self) -> impl Iterator<Item = (ItemType, u64)> + '_ {
        self.caps.iter().map(|(&i, &c)| (i, c))
    }

    /// Apply an advisory wire payload — a `Snapshot` (REPLACE) or a `Delta`
    /// (merge) produced by the server's
    /// [`encode_snapshot`](crate::DimensionalStorage::encode_snapshot) /
    /// [`take_advisory_delta`](crate::DimensionalStorage::take_advisory_delta).
    /// The embedder routes the `BroadcastDimensional` / `SendDimensional`
    /// payload bytes here. Delta bucket values are absolute, so **re-delivery**
    /// is idempotent; the advisory channel is assumed ordered + reliable (a
    /// dropped/reordered delta is not self-healing, but that does not arise on
    /// the lockstep tick transport it rides).
    pub fn apply_advisory(&mut self, bytes: &[u8]) -> Result<(), DimensionalWireError> {
        match decode(bytes)? {
            DimensionalMessage::Snapshot { buckets, caps } => {
                self.buckets = buckets.into_iter().filter(|&(_, b)| b != 0).collect();
                self.caps = caps.into_iter().collect();
            }
            DimensionalMessage::Delta { buckets, caps } => {
                for (item, balance) in buckets {
                    if balance == 0 {
                        self.buckets.remove(&item);
                    } else {
                        self.buckets.insert(item, balance);
                    }
                }
                for (item, cap) in caps {
                    match cap {
                        Some(c) => {
                            self.caps.insert(item, c);
                        }
                        None => {
                            self.caps.remove(&item);
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DimensionalStorage;

    const IRON: ItemType = 1;
    const COPPER: ItemType = 2;

    #[test]
    fn snapshot_replaces_state() {
        let mut mirror = DimensionalPoolMirror::new();
        // Seed with stale state to prove REPLACE (not merge) semantics.
        mirror
            .apply_advisory(&snapshot(&[(IRON, 5), (COPPER, 9)], &[(IRON, 50)]))
            .unwrap();
        mirror
            .apply_advisory(&snapshot(&[(IRON, 100)], &[]))
            .unwrap();
        assert_eq!(mirror.balance(IRON), 100);
        assert_eq!(
            mirror.balance(COPPER),
            0,
            "stale COPPER bucket replaced away"
        );
        assert_eq!(mirror.cap(IRON), None, "stale IRON cap replaced away");
    }

    #[test]
    fn delta_merges_buckets_and_caps() {
        let mut mirror = DimensionalPoolMirror::new();
        mirror
            .apply_advisory(&snapshot(&[(IRON, 10), (COPPER, 20)], &[(IRON, 100)]))
            .unwrap();

        // Delta: IRON balance 10→30, COPPER drained to 0 (removed), cap raised,
        // a new cap set on COPPER, then later cleared.
        mirror
            .apply_advisory(&delta(&[(IRON, 30), (COPPER, 0)], &[(IRON, Some(200))]))
            .unwrap();
        assert_eq!(mirror.balance(IRON), 30);
        assert_eq!(mirror.balance(COPPER), 0, "0-balance bucket removed");
        assert_eq!(mirror.cap(IRON), Some(200));

        mirror.apply_advisory(&delta(&[], &[(IRON, None)])).unwrap();
        assert_eq!(mirror.cap(IRON), None, "cap cleared by the delta");
    }

    #[test]
    fn balances_iterate_in_item_order() {
        let mut mirror = DimensionalPoolMirror::new();
        mirror
            .apply_advisory(&snapshot(&[(COPPER, 2), (IRON, 1)], &[]))
            .unwrap();
        let listed: Vec<_> = mirror.balances().collect();
        assert_eq!(listed, vec![(IRON, 1), (COPPER, 2)]);
    }

    #[test]
    fn mirror_matches_server_snapshot() {
        // End-to-end: the server encodes, the mirror applies, reads agree.
        let mut ds = DimensionalStorage::new();
        ds.pool_mut().credit(IRON, 123);
        ds.set_cap(COPPER, 7);
        let mut mirror = DimensionalPoolMirror::new();
        mirror.apply_advisory(&ds.encode_snapshot()).unwrap();
        assert_eq!(mirror.balance(IRON), ds.balance(IRON));
        assert_eq!(mirror.cap(COPPER), ds.cap(COPPER));
    }

    // --- helpers: build wire payloads directly (crate-internal types) -------

    fn snapshot(buckets: &[(ItemType, u64)], caps: &[(ItemType, u64)]) -> Vec<u8> {
        crate::wire::encode(&DimensionalMessage::Snapshot {
            buckets: buckets.to_vec(),
            caps: caps.to_vec(),
        })
    }

    fn delta(buckets: &[(ItemType, u64)], caps: &[(ItemType, Option<u64>)]) -> Vec<u8> {
        crate::wire::encode(&DimensionalMessage::Delta {
            buckets: buckets.to_vec(),
            caps: caps.to_vec(),
        })
    }
}
