//! Segment-local, consumer-agnostic power buffers.
//!
//! A `PowerBufferArrays` row is a placeable energy store that charges from its
//! power network ∝ satisfaction each tick and is drained by **consumers
//! outside the core** (the consumer addon's flight trips, an out-of-band combat
//! battery) through generation-gated best-effort drains. The core holds **no
//! reservation state** for these buffers — reserve/consume/release protocols
//! live consumer-side (the ledger + stamped-drain pattern).
//!
//! Unlike the deleted slot-bank-bound power-buffer type (which this
//! type replaced in), a row carries no
//! consumer identity and no wake machinery: charging is self-contained, and
//! liveness questions belong to the consumer that owns the drain schedule.
//!
//! ## Slot lifecycle invariants
//!
//! `PowerBufferId` is a narrow `u16` slot index; the per-slot
//! `generations: Vec<PowerBufferGeneration>` sidecar lives inside this struct,
//! consulted at wire ingress via `Universe::validate_power_buffer_ref` and
//! re-gated at apply by [`PowerBufferArrays::drain_checked`] (the drain is
//! deferred-keyed by consumers, so apply-time ABA defense is load-bearing —
//! the slot-bank-generation-gate discipline).
//!
//! The hand-rolled [`PowerBufferArrays::add`] and the
//! [`PowerBufferArrays::remove`] → macro-emitted `mark_removed` paths are the
//! only sanctioned slot-lifecycle mutators. Any new lifecycle-mutating method
//! must touch `is_alive`, `free_list`, `generations`, and every data column a
//! reused slot must not inherit, in one function body.
//!
//! ## Network membership
//!
//! `network_ids` is a **cached** membership column (the factory model): the
//! authoritative membership is the buffer's `nodes` attachment + the
//! world-side node index. The topology-rewrite sites keep the cache fresh
//! via [`PowerBufferArrays::remap_network`] (merge / heir rewrite),
//! per-buffer [`PowerBufferArrays::retarget_network`] (split component
//! walks), and [`PowerBufferArrays::set_attachment`] (attach / detach /
//! node removal). An unattached buffer holds `PowerNetworkId::NONE` and
//! never charges.

use super::network::{POWER_SCALE, PowerNetwork};
use crate::utils::PackedBitmap;
use crate::utils::soa_lifecycle::TombstonedArrays;
use crate::utils::soa_macros::impl_tombstoned_arrays;
use factory_types::{
    CompactEnergy, CompactPower, Power, PowerBufferGeneration, PowerBufferId, PowerNetworkId,
    PowerNodeId, PowerRemainder,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use std::collections::BTreeSet;

/// What a detach-class write displaced — the caller owns the network-side
/// demand bookkeeping (report offline on `old_network` iff
/// `was_charging_online`; after a re-attach the next fill re-reports on the
/// new network from the pre-charge fullness transition) and the world-side
/// node-index entry for `old_node`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DisplacedNetwork {
    /// The node the buffer was attached to (`NONE` = unattached).
    pub old_node: PowerNodeId,
    /// The network the buffer was on before the write (`NONE` = unattached).
    pub old_network: PowerNetworkId,
    /// The buffer's charge rate (the demand magnitude to un-report).
    pub charge_rate: CompactPower,
    /// Whether the buffer was reporting charge demand online.
    pub was_charging_online: bool,
}

/// Segment-local consumer-agnostic power-buffer SoA.
///
/// Bespoke tombstoned SoA: per-tick [`Self::fill_power_buffers`] iteration
/// over narrow `u16` [`PowerBufferId`] keys with a `PackedBitmap` liveness
/// bitmap and parallel `Vec` columns. See the module doc block for the slot
/// lifecycle invariants and the atomicity contract in
/// `crates/factory-core/src/utils/soa_lifecycle.rs`.
///
/// The prior slot-bank fill this fill inherited its
/// formula + wave-head position from was deleted with the slot-bank
/// mechanism in — this is now the only per-tick buffer charge
/// path.
#[derive(Default, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct PowerBufferArrays {
    // === HOT PATH (fill_power_buffers — every tick) ===
    /// Current charge (Joules). Invariant: `charge[i] <= capacity[i]` for
    /// every live row (checked by [`Self::sanity_check`]).
    charge: Vec<CompactEnergy>,
    /// Maximum capacity (Joules).
    capacity: Vec<CompactEnergy>,
    /// Charge rate (J/tick at 100% satisfaction).
    charge_rate: Vec<CompactPower>,
    /// Cached power-network membership (`NONE` = unattached, never charges).
    /// See the module doc's "Network membership".
    network_ids: Vec<PowerNetworkId>,
    /// The power node this buffer is attached to (`NONE` = unattached) —
    /// the **authoritative** membership; `network_ids` is its cached
    /// resolution. Written only by the world-tier attach/detach/node-removal
    /// paths (never by segment-tier ops).
    nodes: Vec<PowerNodeId>,
    /// Fractional energy accumulator: sub-unit remainder from
    /// `charge_rate * satisfaction / POWER_SCALE` across ticks, preventing
    /// truncation dead zones for small charge rates or partial satisfaction.
    energy_remainder: Vec<PowerRemainder>,
    /// Whether this buffer's charge demand is currently reported as online
    /// on its power network. Used to avoid redundant atomic updates.
    is_charging_online: PackedBitmap,

    // === Generational slot reuse ===
    /// Per-slot generation counters for stale ID detection.
    generations: Vec<PowerBufferGeneration>,
    /// Bitmap tracking live (non-tombstoned) slots.
    is_alive: PackedBitmap,
    /// Min-first set of reusable slot indices.
    free_list: BTreeSet<u16>,
    /// Number of dead (tombstoned) slots.
    dead_count: usize,
}

impl_tombstoned_arrays!(
    PowerBufferArrays,
    PowerBufferId,
    narrow,
    u16,
    generation = PowerBufferGeneration,
    columns = [
        charge,
        capacity,
        charge_rate,
        network_ids,
        nodes,
        energy_remainder,
        bitmap(is_charging_online),
    ]
);

impl PowerBufferArrays {
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a buffer (unattached — `network_ids = NONE`, charge 0) and
    /// returns its slot id.
    pub fn add(&mut self, capacity: CompactEnergy, charge_rate: CompactPower) -> PowerBufferId {
        if let Some(reuse_idx) = self.free_list.pop_first() {
            let idx = reuse_idx as usize;
            self.generations[idx] = self.generations[idx].bumped();
            self.is_alive.set(idx);
            self.charge[idx] = 0;
            self.capacity[idx] = capacity;
            self.charge_rate[idx] = charge_rate;
            self.network_ids[idx] = PowerNetworkId::NONE;
            self.nodes[idx] = PowerNodeId::NONE;
            self.energy_remainder[idx] = 0;
            self.is_charging_online.clear_bit(idx);
            self.dead_count -= 1;
            PowerBufferId::new(reuse_idx)
        } else {
            let idx = self.charge.len();
            debug_assert!(
                idx < factory_types::SEGMENT_LOCAL_ID_CAP,
                "PowerBufferId space exhausted: append would mint the NONE sentinel"
            );
            self.is_alive.resize(idx + 1);
            self.is_alive.set(idx);
            self.generations.push(PowerBufferGeneration::ZERO);
            self.charge.push(0);
            self.capacity.push(capacity);
            self.charge_rate.push(charge_rate);
            self.network_ids.push(PowerNetworkId::NONE);
            self.nodes.push(PowerNodeId::NONE);
            self.energy_remainder.push(0);
            self.is_charging_online.resize(idx + 1);
            PowerBufferId::new(idx as u16)
        }
    }

    /// Returns `true` if another id can be minted without exceeding the
    /// segment-local id-space cap (`SEGMENT_LOCAL_ID_CAP`): either a tombstoned
    /// slot is free for reuse, or the high-water length is still below the cap.
    /// The free-list reuse branch is never gated — a container at the cap with
    /// freed slots still reports capacity.
    #[inline]
    pub fn has_capacity(&self) -> bool {
        !self.free_list.is_empty() || self.generations.len() < factory_types::SEGMENT_LOCAL_ID_CAP
    }

    /// Removes a buffer, freeing its slot for reuse. Returns what the removal
    /// displaced (`None` iff the id was already dead/stale) — the caller owns
    /// reporting the demand offline and detaching the world-side node index
    /// entry.
    pub fn remove(&mut self, id: PowerBufferId) -> Option<DisplacedNetwork> {
        if !self.is_valid(id) {
            return None;
        }
        let idx = id.idx();
        let displaced = DisplacedNetwork {
            old_node: self.nodes[idx],
            old_network: self.network_ids[idx],
            charge_rate: self.charge_rate[idx],
            was_charging_online: self.is_charging_online.get(idx),
        };

        // Clear all data fields to defaults before tombstoning so a reused
        // slot inherits nothing.
        self.charge[idx] = 0;
        self.capacity[idx] = 0;
        self.charge_rate[idx] = 0;
        self.network_ids[idx] = PowerNetworkId::NONE;
        self.nodes[idx] = PowerNodeId::NONE;
        self.energy_remainder[idx] = 0;
        self.is_charging_online.clear_bit(idx);

        self.mark_removed(id);
        Some(displaced)
    }

    /// Writes the node attachment + cached network membership (the
    /// world-tier attach / detach / node-removal paths). Clears
    /// `is_charging_online` — the caller un-reports the displaced demand;
    /// the next fill re-reports on the new network from the pre-charge
    /// fullness transition (a ≤1-tick demand gap, identical on every peer).
    /// Returns `None` iff the id is dead/stale.
    pub fn set_attachment(
        &mut self,
        id: PowerBufferId,
        node: PowerNodeId,
        network: PowerNetworkId,
    ) -> Option<DisplacedNetwork> {
        if !self.is_valid(id) {
            return None;
        }
        let idx = id.idx();
        let displaced = DisplacedNetwork {
            old_node: self.nodes[idx],
            old_network: self.network_ids[idx],
            charge_rate: self.charge_rate[idx],
            was_charging_online: self.is_charging_online.get(idx),
        };
        self.nodes[idx] = node;
        self.network_ids[idx] = network;
        self.is_charging_online.clear_bit(idx);
        Some(displaced)
    }

    /// Rewrites the cached network **only**, preserving the node attachment
    /// and the `is_charging_online` flag — the network-split component walk
    /// (the caller transfers the buffer's reported demand between the
    /// networks in bulk, so there is no demand gap). Returns
    /// `(charge_rate, is_charging_online)` for that accounting, or `None`
    /// iff the id is dead/stale.
    pub fn retarget_network(
        &mut self,
        id: PowerBufferId,
        network: PowerNetworkId,
    ) -> Option<(CompactPower, bool)> {
        if !self.is_valid(id) {
            return None;
        }
        let idx = id.idx();
        self.network_ids[idx] = network;
        Some((self.charge_rate[idx], self.is_charging_online.get(idx)))
    }

    /// Rewrites every live row on `old_network` to `new_network` — the
    /// network-merge remap (the `FactoryArrays::remap_power_network` shape).
    /// Demand flags are left as-is: the merge transfers the absorbed
    /// network's online counters to the heir wholesale, so a row's reported
    /// demand rides the network object, not this column.
    pub fn remap_network(&mut self, old_network: PowerNetworkId, new_network: PowerNetworkId) {
        for i in 0..self.network_ids.len() {
            if self.is_alive.get(i) && self.network_ids[i] == old_network {
                self.network_ids[i] = new_network;
            }
        }
    }

    /// Fills buffers based on network satisfaction ratios and reports
    /// charging-demand transitions on the power networks (the fractional
    /// accumulator prevents truncation dead zones for small charge rates
    /// or partial satisfaction; demand is decided on pre-charge fullness).
    pub fn fill_power_buffers(&mut self, satisfactions: &[u64], networks: &[&PowerNetwork]) {
        for i in 0..self.network_ids.len() {
            if !self.is_alive.get(i) {
                continue;
            }

            let network_id = self.network_ids[i];
            if network_id.is_none() {
                continue;
            }

            let satisfaction = satisfactions
                .get(network_id.0 as usize)
                .copied()
                .unwrap_or(0);

            // Demand is decided by fullness at the START of the tick, BEFORE
            // charging: a buffer below capacity draws from the network this
            // tick, so it must report charge demand even if `charge_rate`
            // tops it back off within the tick. Deciding on the post-charge
            // level would let a buffer drained ≤ charge_rate/tick refill
            // silently and never load the network ("free" charge).
            let was_full = self.charge[i] >= self.capacity[i];

            if satisfaction > 0 {
                // Accumulate charge_rate energy per tick at 100% satisfaction,
                // in one step with the fractional accumulator to avoid
                // truncation dead zones.
                const DIVISOR: u64 = POWER_SCALE;
                let energy_scaled = self.charge_rate[i] as u64 * satisfaction;
                let accum = self.energy_remainder[i] as u64 + energy_scaled;
                let add_amount = accum / DIVISOR;
                self.energy_remainder[i] = (accum % DIVISOR) as PowerRemainder;

                let new_charge = (self.charge[i] as u64 + add_amount).min(self.capacity[i] as u64);
                self.charge[i] = new_charge as CompactEnergy;
            }

            // Report charging demand transitions off the pre-charge fullness.
            let charge_rate = self.charge_rate[i] as Power;
            if charge_rate > 0 {
                if !was_full && !self.is_charging_online.get(i) {
                    if let Some(network) = networks.get(network_id.0 as usize) {
                        network.report_consumer_online(charge_rate);
                    }
                    self.is_charging_online.set(i);
                } else if was_full && self.is_charging_online.get(i) {
                    if let Some(network) = networks.get(network_id.0 as usize) {
                        network.report_consumer_offline(charge_rate);
                    }
                    self.is_charging_online.clear_bit(i);
                }
            }
        }
    }

    /// Generation-gated best-effort drain — the apply-time ABA defense for
    /// deferred-keyed consumer drains (the slot-bank-generation-gate
    /// discipline). If
    /// `claimed_generation` does not match the live slot generation (the
    /// buffer was removed, or removed and the slot reused, between the
    /// consumer's stamp and this apply), the drain is **skipped** — it debits
    /// nothing and returns 0. On a match it clamps to the available charge
    /// and returns the amount actually drained.
    pub fn drain_checked(
        &mut self,
        id: PowerBufferId,
        claimed_generation: PowerBufferGeneration,
        amount: CompactEnergy,
    ) -> CompactEnergy {
        match self.generation(id.idx()) {
            Some(live) if live == claimed_generation => self.drain_best_effort(id, amount),
            _ => 0,
        }
    }

    /// Best-effort, infallible-at-apply drain: debits `min(amount, charge)`
    /// and returns the amount actually drained (0 for a dead/stale id).
    /// Callers holding a fresh id may use this directly; deferred-keyed
    /// callers use [`Self::drain_checked`].
    pub fn drain_best_effort(&mut self, id: PowerBufferId, amount: CompactEnergy) -> CompactEnergy {
        if !self.is_valid(id) {
            return 0;
        }
        let idx = id.idx();
        let drained = amount.min(self.charge[idx]);
        self.charge[idx] -= drained;
        drained
    }

    /// Adds charge directly, clamped to capacity (no-op for a dead id).
    /// Test/setup convenience — production charging is exclusively the
    /// per-tick network fill ([`Self::fill_power_buffers`]); callers in
    /// lockstep contexts must apply it identically on every peer (it
    /// mutates hashed segment state).
    pub fn add_charge(&mut self, id: PowerBufferId, amount: CompactEnergy) {
        if !self.is_valid(id) {
            return;
        }
        let idx = id.idx();
        self.charge[idx] = self.charge[idx]
            .saturating_add(amount)
            .min(self.capacity[idx]);
    }

    /// Current charge (`None` for a dead id).
    pub fn charge(&self, id: PowerBufferId) -> Option<CompactEnergy> {
        self.is_valid(id).then(|| self.charge[id.idx()])
    }

    /// Capacity (`None` for a dead id).
    pub fn capacity(&self, id: PowerBufferId) -> Option<CompactEnergy> {
        self.is_valid(id).then(|| self.capacity[id.idx()])
    }

    /// Charge rate (`None` for a dead id).
    pub fn charge_rate(&self, id: PowerBufferId) -> Option<CompactPower> {
        self.is_valid(id).then(|| self.charge_rate[id.idx()])
    }

    /// Cached network membership (`None` for a dead id; `Some(NONE)` =
    /// alive but unattached).
    pub fn network(&self, id: PowerBufferId) -> Option<PowerNetworkId> {
        self.is_valid(id).then(|| self.network_ids[id.idx()])
    }

    /// Node attachment (`None` for a dead id; `Some(NONE)` = alive but
    /// unattached).
    pub fn node(&self, id: PowerBufferId) -> Option<PowerNodeId> {
        self.is_valid(id).then(|| self.nodes[id.idx()])
    }

    /// Slot generation — for consumers stamping a claim at link/commit time.
    ///
    /// **Liveness-blind**: reads the retained generation sidecar directly, so
    /// a tombstoned-but-not-yet-reused slot returns its retained value
    /// (`Some`); `None` means only an out-of-range index. Liveness is a
    /// separate gate at wire ingress (`Universe::validate_power_buffer_ref`);
    /// see `world::power_api`'s `AttachPowerBuffer` apply, which re-checks
    /// `node()` after this generation match precisely because the match alone
    /// does not imply the slot is alive.
    pub fn generation_of(&self, id: PowerBufferId) -> Option<PowerBufferGeneration> {
        self.generation(id.idx())
    }

    /// Returns `(network_id, charge_rate)` pairs for all currently-online
    /// buffer charge demand. Call before removing a segment, then report
    /// offline on each network to clean up phantom demand (the deleted
    /// slot-bank-bound power buffer's `online_charging_demand` twin).
    pub fn online_charging_demand(&self) -> impl Iterator<Item = (PowerNetworkId, Power)> + '_ {
        self.is_charging_online
            .iter_set_bits()
            .map(|i| (self.network_ids[i], self.charge_rate[i] as Power))
    }

    /// Cached network ids for every live **attached** row (non-`NONE`
    /// network). The membership invariant walked by
    /// `World::sanity_check_power`: each must resolve to a live network —
    /// a stale cached id (the class) would otherwise charge silently
    /// from a reused/gap network slot.
    #[cfg(feature = "sanity-check")]
    pub fn attached_networks(&self) -> impl Iterator<Item = PowerNetworkId> + '_ {
        self.is_alive
            .iter_set_bits()
            .map(|i| self.network_ids[i])
            .filter(|n| !n.is_none())
    }

    /// Verifies internal invariants. Gated behind `--features sanity-check`.
    ///
    /// Invariants:
    /// - Column length drift (via `sanity_check_tombstone_invariants`).
    /// - `charge[i] <= capacity[i]` for every live row (the fill clamps and
    ///   the drains only subtract, so a violation indicates a lifecycle
    ///   mutator skipped a column).
    #[cfg(feature = "sanity-check")]
    pub fn sanity_check(&self) {
        let len = self.charge.len();
        self.sanity_check_tombstone_invariants(len);
        for i in 0..len {
            if !self.is_alive.get(i) {
                continue;
            }
            debug_assert!(
                self.charge[i] <= self.capacity[i],
                "power buffer {} charge {} exceeds capacity {}",
                i,
                self.charge[i],
                self.capacity[i]
            );
            debug_assert!(
                !self.nodes[i].is_none() || self.network_ids[i].is_none(),
                "power buffer {} has a cached network without a node attachment",
                i
            );
        }
    }
}
