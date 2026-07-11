//! The external `SpatialSim` driver.
//!
//! Owns the drone/spatial runtime state layered on top of
//! `factory_core::world::Universe`: drone networks,
//! the per-segment scheduler-facing spatial state, the transport-cost
//! registry, the cancel-lane apply queues, and the render-only
//! `active_flights` registry. [`SpatialSim::tick`] invokes `Universe`'s
//! `pub` phase seams and never lets `core`
//! call back into spatial (the closed-core layering).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex, mpsc};
use std::thread::JoinHandle;

use crate::messages::{
    BouncedRedeposit, CancelFlightRef, CancelOp, CapacityUpdate, CargoDropped, DemandExpired,
    FlightDirection, FlightDisposition, FlightInfo, WithdrawBounceSweep,
};
use factory_core::port::effect::StructuralEvent;
use factory_core::port::effect::{
    CoreCorrelationId, CoreEffect, CorePort, EffectKind, EnqueuedEffect,
};
use factory_core::port::{DepositBounce, SlotBankConfig, SlotInfo};
use factory_core::utils::TombstonedArrays;
use factory_core::world::{
    CommitFailures, CommitResult, PendingSlotBankId, Segment, SegmentMutationBatch, Universe,
};
use factory_spatial::{GlobalPosition, TransportSeed};
use factory_types::{
    CompactEnergy, DroneNetworkId, FlightId, ItemType, PortId, PowerBufferGeneration,
    PowerBufferId, RequestId, ScheduledMutationHandle, SegmentId, SlotBankGeneration, SlotBankId,
    SlotBankRef, SlotId, Ticks, TransportCostConfigId, TransportMode, WorldId, tick_later,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use tracing::info_span;

use crate::cache::SupplierCache;
use crate::construction::{
    ConstructionArrival, ConstructionCommitRequest, ConstructionDepot, ConstructionEvent,
    ConstructionFlightArrays, ConstructionFlightState, ConstructionOutputs, ConstructionPowerDrain,
    ConstructionSubsystem, DispatchMaterialOutcome, GhostId, GhostSpec, GhostState,
    MIN_CONSTRUCTION_TRAVEL_TICKS, MaterialDepositBack, MaterialLine, PendingGhostPlacement,
};
use crate::drone_coord::{CollectedPending, NetworkOutputs};
use crate::mutation::{DroneCountChange, DroneError};
use crate::network::{CarryHomeRedeposit, DroneNetwork};
use crate::segment_spatial_state::{
    SchedulerApplyEvent, SchedulerEventKind, SchedulerEventKindTag, SegmentSpatialState,
};
use crate::transport::TransportDistance;
use crate::transport_cost::{TransportCostConfig, TransportCostConfigRegistry};

/// Observed state of a station for query APIs.
///
/// The joined view across the crate cut: the core-owned half
/// ([`factory_core::port::SlotBankInfo`] — config + per-slot state) plus
/// the spatial-owned `coordinates` / `network_id` and drone counts.
/// Built by [`SpatialSim::station_info`].
///
/// Carries no energy fields: station trip energy lives on
/// the linked segment `PowerBufferArrays` row, read through the
/// spatial `power_source` link, not on the station.
#[derive(Debug, Clone, Default)]
pub struct StationInfo {
    /// Station configuration.
    pub config: SlotBankConfig,
    /// Station coordinates.
    pub coordinates: GlobalPosition,
    /// Drone network ID.
    pub network_id: DroneNetworkId,
    /// Per-slot state.
    pub slots: Vec<SlotInfo>,
    /// Available local drones.
    pub available_local_drones: u16,
    /// In-flight local drones.
    pub in_flight_local_drones: u16,
    /// Available global drones.
    pub available_global_drones: u16,
    /// In-flight global drones.
    pub in_flight_global_drones: u16,
}

/// The Return-side spatial scheduler event from just the owner triple
/// (`src` segment + station + transport mode) plus the owner
/// `station_generation` stamp.
///
/// Single source of truth for the Return-tick shape at flight commit.
/// Callers: [`SpatialSim::enqueue_flight_events`] and
/// [`SpatialSim::collect_flight_events`] (the two flight-commit
/// ingress paths). The `SpatialSim::cancel` Converted re-queue does
/// NOT call this helper — it reuses the
/// **original swept Return event verbatim** to preserve the
/// flight-commit-time `station_generation` stamp (re-composing here
/// at cancel-apply time would read the owner's CURRENT generation,
/// which is NEW's if the owner has already been removed-and-readded
/// by then, defeating the ABA gate).
///
/// Return is a spatial-only event: no substrate
/// side, just the reservoir increment + scheduler wake encoded in
/// [`SchedulerEventKind::Return`]. Per closed-core-boundary §2.4 the
/// "drone-return wake leaves with the reservoir to the spatial
/// scheduler" — this function implements exactly that.
fn return_scheduler_event(
    correlation: factory_core::port::effect::CoreCorrelationId,
    src_station: SlotBankId,
    transport_mode: TransportMode,
    station_generation: SlotBankGeneration,
) -> SchedulerApplyEvent {
    SchedulerApplyEvent {
        correlation,
        kind: SchedulerEventKind::Return {
            owner: PortId {
                bank: src_station,
                slot: SlotId(0),
            },
            station_generation,
            mode: transport_mode,
        },
    }
}

/// Resolves a flight's per-effect [`CoreEffect`] for one substrate
/// [`EffectKind`]: only the three substrate-side kinds
/// (`EnergyWithdraw` / `Withdraw` / `Deposit`) — the agent-side
/// Dispatch / Return reservoir bookkeeping rides spatial-side
/// scheduler events composed by [`SpatialSim::enqueue_flight_events`]
/// directly (not via this function).
///
/// The `port` segment derived per direction equals the segment
/// [`SpatialSim::enqueue_flight_events`] routes the effect onto, so a
/// correctly-routed enqueue never lands an effect on the wrong
/// segment.
///
/// `station_generation` is the target station's generation at enqueue
/// time (station-slot ABA defense — see [`CoreEffect`] doc) and
/// must be captured by the caller INSIDE the per-segment lock that
/// owns the target station's `SlotBankArrays`. Per-kind target:
/// * `EnergyWithdraw` — owner station (`flight.src.local` on
///   `flight.src.segment`; the drain's buffer identity is the
///   flight's **carried** commit stamp, never re-derived — callers
///   only bucket this kind for a stamped flight
///   (`power_source != NONE`)).
/// * `Withdraw` — supplier station (PUSH=src, PULL=dst).
/// * `Deposit` — demander station (PUSH=dst, PULL=src).
fn core_effect_for(
    kind: EffectKind,
    flight: &FlightInfo,
    station_generation: SlotBankGeneration,
) -> CoreEffect {
    match kind {
        EffectKind::EnergyWithdraw => CoreEffect::PowerBufferDrain {
            buffer: flight.power_source,
            buffer_generation: flight.power_source_generation,
            owner: flight.src.local,
            owner_generation: station_generation,
            amount: flight.energy_cost,
        },
        EffectKind::Withdraw => {
            let (segment, station, slot) = match flight.direction {
                FlightDirection::Push => (flight.src.segment, flight.src.local, flight.src_slot),
                FlightDirection::Pull => (flight.dst.segment, flight.dst.local, flight.dst_slot),
            };
            CoreEffect::PortWithdraw {
                port: CorePort {
                    segment,
                    port: PortId {
                        bank: station,
                        slot,
                    },
                },
                bank_generation: station_generation,
                item: flight.item_type,
                qty: flight.quantity,
            }
        }
        EffectKind::Deposit => {
            let (segment, station, slot) = match flight.direction {
                FlightDirection::Push => (flight.dst.segment, flight.dst.local, flight.dst_slot),
                FlightDirection::Pull => (flight.src.segment, flight.src.local, flight.src_slot),
            };
            CoreEffect::PortDeposit {
                port: CorePort {
                    segment,
                    port: PortId {
                        bank: station,
                        slot,
                    },
                },
                bank_generation: station_generation,
                item: flight.item_type,
                qty: flight.quantity,
            }
        }
    }
}

/// The cargo SUPPLIER endpoint `(segment, station, slot)` for a flight — the
/// `Withdraw` target. PUSH supplies from `src`, PULL from `dst`. Single
/// source of truth for "which endpoint supplies": `reserve_flight_outgoing`
/// takes the `(station, slot)` and `target_station_for(Withdraw, _)` delegates
/// here for the `(segment, station)`, so the Push/Pull selection lives in one
/// place.
fn flight_supplier(flight: &FlightInfo) -> (SegmentId, SlotBankId, SlotId) {
    match flight.direction {
        FlightDirection::Push => (flight.src.segment, flight.src.local, flight.src_slot),
        FlightDirection::Pull => (flight.dst.segment, flight.dst.local, flight.dst_slot),
    }
}

/// Helper for [`core_effect_for`] callers: returns the target station's
/// `(segment, station_id)` for a given `(kind, flight)`. Pure routing —
/// no segment access — so callers can decide which segment lock to
/// take before reading the generation.
fn target_station_for(kind: EffectKind, flight: &FlightInfo) -> (SegmentId, SlotBankId) {
    match kind {
        EffectKind::EnergyWithdraw => (flight.src.segment, flight.src.local),
        EffectKind::Withdraw => {
            let (seg, station, _slot) = flight_supplier(flight);
            (seg, station)
        }
        EffectKind::Deposit => match flight.direction {
            FlightDirection::Push => (flight.dst.segment, flight.dst.local),
            FlightDirection::Pull => (flight.src.segment, flight.src.local),
        },
    }
}

/// Outcome of [`SpatialSim::reserve_flight_outgoing`]. Distinguishes
/// the EXPECTED belt-race shortfall from a malformed flight so the callers
/// can keep the right loud/quiet posture:
/// * `Reserved` — the outgoing cargo was reserved; the flight proceeds.
/// * `Insufficient` — live `available_to_supply < quantity`. EXPECTED: the
///   supplier cache is only refreshed every `CAPACITY_BROADCAST_INTERVAL`
///   ticks, so a belt can drain the live slot between broadcasts and the
///   scheduler commits against stale availability. Drop the flight quietly
///   (roll back energy); the demander re-requests next broadcast.
/// * `InvalidSlot` — `slot_available_to_supply` returned `None`, i.e. a
///   dead/OOB supplier slot on a segment the peer HOLDS. The
///   `reject_invalid_flight_targets` pre-pass
///   validates the station but NOT the slot index, so this is the
///   slot-level tripwire: a malformed flight the scheduler should never
///   commit. Drop + roll back energy AND `debug_assert!` at the caller —
///   **after the segment lock is released** (a panic under the lock would
///   poison the `Mutex`; the no-poison contract).
/// * `ItemTypeMismatch` — the supplier slot's configured `item_type` no
///   longer matches the flight's. EXPECTED: a user re-typed the supply
///   slot (`SetItemType` / a `SetMode` that flips it off supply) between
///   the scheduler's decision and this enqueue. The queued `PortWithdraw`
///   is type-blind, so committing here would drain the slot's now-different
///   stock and deliver it as the flight's original item. Drop quietly
///   (roll back energy), like `Insufficient`; the demander re-requests
///   against the slot's new advertisement. This is the enqueue-time half
///   of the cross-item-withdrawal guard (the withdraw-apply half lives in
///   `Segment::apply_due_port_effects`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OutgoingReserveOutcome {
    Reserved,
    Insufficient,
    InvalidSlot,
    ItemTypeMismatch,
}

/// Which `active_flights` rows
/// [`SpatialSim::compose_cleanup_from_flight_registry`] composes cancels
/// from, keyed by each flight's `network_id`. The two variants partition
/// the registry against a station's *current* network so the two callers
/// (network-gone fallback + station-removal complement sweep) never
/// double-cancel a correlation.
#[derive(Clone, Copy)]
enum FlightRegistryScope {
    /// Flights whose `network_id == id` — the network-gone fallback (the
    /// station's current network was removed while its flights were still
    /// airborne).
    Network(DroneNetworkId),
    /// Flights whose `network_id != id` — the station-removal complement
    /// sweep for straddling flights left in *other* networks by a prior
    /// `SetStationNetwork` re-home.
    AllExcept(DroneNetworkId),
}

impl FlightRegistryScope {
    #[inline]
    fn includes(self, network_id: DroneNetworkId) -> bool {
        match self {
            Self::Network(id) => network_id == id,
            Self::AllExcept(id) => network_id != id,
        }
    }
}

/// Per-disposition cancel-lane masks (split substrate /
/// spatial, mirroring the dual-queue model). The two halves
/// are swept independently in `SpatialSim::cancel`:
/// `seg.port_state_mut().sweep_effects(correlation, masks.substrate)`
/// + `spatial.sweep_scheduler_events(correlation, masks.spatial)`.
///
/// Per-disposition masks:
/// * `OwnerKilledOutbound`
///   ⇒ substrate `[EnergyWithdraw, Withdraw, Deposit]` + spatial
///   `[Dispatch, Return, DeliveryCleanup]`.
///   `DeliveryCleanup` rides the spatial mask in lockstep
///   with the substrate `Deposit` — cargo never reaches the
///   demander, so the cleanup must not fire either. The cancel path
///   (`SpatialSim::cancel` step 1) continues to own the demander-
///   side `pending_requests.remove` directly for this disposition.
/// * `OwnerKilledReturning` ⇒ substrate `[]` +
///   spatial `[Return]` (return-tick has no substrate side;
///   `DeliveryCleanup` already fired at delivery tick → not in mask).
/// * `Converted { .. }` ⇒ substrate is **direction-keyed**:
///   PUSH → `[Withdraw]`, PULL → `[Withdraw, Deposit]`; spatial
///   `[Return, DeliveryCleanup]` for both. PULL keeps the original
///   `[Withdraw, Deposit]` rationale — cargo returns to source instead of
///   delivering, so the paired `DeliveryCleanup` must also sweep, and the
///   home `Deposit` targets an *alive* station (the demander/owner) and
///   would deliver a phantom if not swept. PUSH sweeps `[Withdraw]` only:
///   the demander `Deposit` always targets the *removed* demander (PUSH
///   `Converted` = the far demander was removed), so it ABA-skips at apply
///   on its own and never needs sweeping. Suppressing the `[Deposit]`
///   sweep is *load-bearing* for the carry-home — the redirect deposit
///   (back to the supplier) shares the flight's `correlation`, so a
///   `[Deposit]` sweep would delete it and lose the cargo.
///   `EnergyWithdraw` is intentionally OMITTED for both: a Converted
///   flight still physically flies a round-trip on the re-routed return,
///   so the energy is genuinely consumed at `dispatch_tick`. The
///   `PowerBufferDrain` stays queued and fires normally (the
///   server-only ledger entry retires via the strictly-past sweep).
///   Adding `EnergyWithdraw` to this mask would silently refund a
///   physically-flown trip (skip the drain), corrupting energy
///   conservation.
/// * `AgedOut` ⇒ both empty.
struct CancelMasks {
    substrate: &'static [EffectKind],
    spatial: &'static [SchedulerEventKindTag],
}

impl CancelMasks {
    const EMPTY: Self = Self {
        substrate: &[],
        spatial: &[],
    };
}

/// `direction` is the cancelled flight's `FlightDirection` (from
/// `op.flight`), needed only to key the `Converted` substrate mask
/// (PUSH `[Withdraw]` vs PULL `[Withdraw, Deposit]`); `None` (only
/// reachable for `AgedOut`, whose `op.flight` is `None` and which
/// returns the empty mask anyway) falls back to the conservative
/// both-leg sweep.
fn cancel_sweep_kinds(
    disposition: FlightDisposition,
    direction: Option<FlightDirection>,
) -> CancelMasks {
    match disposition {
        FlightDisposition::OwnerKilledOutbound => CancelMasks {
            substrate: &[
                EffectKind::EnergyWithdraw,
                EffectKind::Withdraw,
                EffectKind::Deposit,
            ],
            spatial: &[
                SchedulerEventKindTag::Dispatch,
                SchedulerEventKindTag::Return,
                SchedulerEventKindTag::DeliveryCleanup,
            ],
        },
        FlightDisposition::OwnerKilledReturning => CancelMasks {
            substrate: &[],
            spatial: &[SchedulerEventKindTag::Return],
        },
        FlightDisposition::Converted { .. } => CancelMasks {
            // PUSH: `[Withdraw]` only — the demander deposit ABA-skips on
            // its own and the same-`correlation` carry-home redirect must
            // survive. PULL (and the unreachable `None`):
            // `[Withdraw, Deposit]` — the home deposit targets an alive
            // station and would deliver a phantom if not swept.
            substrate: match direction {
                Some(FlightDirection::Push) => &[EffectKind::Withdraw],
                _ => &[EffectKind::Withdraw, EffectKind::Deposit],
            },
            spatial: &[
                SchedulerEventKindTag::Return,
                SchedulerEventKindTag::DeliveryCleanup,
            ],
        },
        FlightDisposition::AgedOut => CancelMasks::EMPTY,
    }
}

/// Composes the drone-private `DeliveryCleanup` event paired with a
/// flight's substrate `PortDeposit`. Returned
/// triple is `(demander_segment, delivery_tick, event)` — the caller
/// routes onto the appropriate `SegmentSpatialState`.
///
/// The `demander` `PortId` derived here equals the substrate
/// `PortDeposit`'s `port` (verified by `core_effect_for`'s
/// `EffectKind::Deposit` arm — both use the same direction-keyed
/// `(dst, dst_slot)` / `(src, src_slot)` table). `apply_scheduler_event`
/// `debug_assert!`s the match against the `pending` entry's
/// `(station_id, slot_id)` at fire time as the loud-fail tripwire for
/// any mis-enqueueing regression.
fn compose_delivery_cleanup(flight: &FlightInfo) -> (SegmentId, Ticks, SchedulerApplyEvent) {
    let (segment, station, slot, delivery_tick) = match flight.direction {
        FlightDirection::Push => (
            flight.dst.segment,
            flight.dst.local,
            flight.dst_slot,
            flight.dst_arrival_tick,
        ),
        FlightDirection::Pull => (
            flight.src.segment,
            flight.src.local,
            flight.src_slot,
            flight.return_tick,
        ),
    };
    let event = SchedulerApplyEvent {
        correlation: flight.request_id,
        kind: SchedulerEventKind::DeliveryCleanup {
            demander: PortId {
                bank: station,
                slot,
            },
        },
    };
    (segment, delivery_tick, event)
}

/// Resolves a construction material bill against the depot material
/// station's typed **demand** slots: line i → the first (lowest-index)
/// demand slot whose item-type filter equals the line's item, or `None`
/// if any line has no matching slot. A pure function of the replicated
/// station config — and config only changes in the pre-tick apply slot,
/// so the decider's `pre_core` gate and the post-wave material helper
/// resolve identically within a tick, on every peer. Duplicate bill
/// items resolve to the same slot (their reservations and withdraws
/// stack).
fn resolve_bill_slots(config: &SlotBankConfig, bill: &[(ItemType, u16)]) -> Option<Vec<SlotId>> {
    let mut slots = Vec::with_capacity(bill.len());
    for &(item, _) in bill {
        let idx = config
            .slots
            .iter()
            .position(|sc| sc.is_demand() && sc.item_type == Some(item))?;
        slots.push(SlotId(idx as u32));
    }
    Some(slots)
}

/// The construction decider's per-ghost **material gate** (server,
/// `pre_core`): every bill line's resolved demand slot must
/// cover its `qty` out of boundary `available_to_supply` minus this
/// scan's `running` same-tick debits (two same-tick dispatches cannot
/// double-count one slot — the materials analog of the power budget).
/// Reads boundary state only; the real `reserved_outgoing` lands at the
/// shared post-wave helper. `false` ⇒ skip the ghost this tick (the
/// skip-scan never head-of-line-blocks): the depot has no live material
/// link (dead/reused per the place-time generation claim), a line has no
/// matching typed demand slot, or a line is short. A passing bill folds
/// its trial debits into `running`.
fn construction_material_gate(
    core: &Universe,
    depot: &ConstructionDepot,
    bill: &[(ItemType, u16)],
    running: &mut BTreeMap<SlotId, u32>,
) -> bool {
    if bill.is_empty() {
        return true;
    }
    if !depot.has_material_station() {
        return false;
    }
    let station = depot.material_station.local;
    let Some(seg_arc) = core.segment_arc(depot.material_station.segment) else {
        return false;
    };
    let seg = seg_arc.lock().expect("segment lock poisoned");
    let arrays = seg.port_state().slot_banks();
    // Owner identity: live + the depot's place-time generation claim (a
    // removed/reused link never dispatches a bill-carrying ghost).
    if !arrays.is_valid(station)
        || arrays.generation(station.idx()).map(u16::from)
            != Some(depot.material_station_generation)
    {
        return false;
    }
    let Some(slots) = arrays
        .config(station)
        .and_then(|c| resolve_bill_slots(c, bill))
    else {
        return false;
    };
    let Some(slot_states) = arrays.slot_bank(station) else {
        return false;
    };
    // Trial debits so duplicate items WITHIN one bill stack correctly;
    // folded into the scan's `running` only when the whole bill passes.
    let mut trial: BTreeMap<SlotId, u32> = BTreeMap::new();
    for (&(_, qty), &slot) in bill.iter().zip(&slots) {
        let available = u32::from(slot_states.available_to_supply(slot.idx()).unwrap_or(0));
        let claimed =
            running.get(&slot).copied().unwrap_or(0) + trial.get(&slot).copied().unwrap_or(0);
        if available < claimed + u32::from(qty) {
            return false;
        }
        *trial.entry(slot).or_insert(0) += u32::from(qty);
    }
    for (slot, qty) in trial {
        *running.entry(slot).or_insert(0) += qty;
    }
    true
}

/// The reserve + pickup-enqueue half of the shared post-wave
/// dispatch-material helper, under **one** material-segment lock:
/// re-gates the owner identity, re-resolves the bill's slots (config is
/// tick-stable, so this equals the decider's resolution), applies a
/// **checked** `reserve_outgoing` per line (live re-check — the wave
/// between the decider's boundary read and this post-wave step may have
/// drained the slot; the logistics `reserve_flight_outgoing` belt-race
/// posture: expected, silent, rolled back), and on success enqueues each
/// line's pickup `PortWithdraw` keyed `pickup_tick` and returns the
/// stamped [`MaterialLine`]s. `None` ⇒ nothing was mutated (any partial
/// reserves were unwound) and the caller aborts the dispatch in place.
fn reserve_and_enqueue_pickups(
    core: &Universe,
    depot: &ConstructionDepot,
    bill: &[(ItemType, u16)],
    correlations: &[CoreCorrelationId],
    pickup_tick: Ticks,
) -> Option<Vec<MaterialLine>> {
    let station = depot.material_station.local;
    let mseg = depot.material_station.segment;
    let seg_arc = core.segment_arc(mseg)?;
    let mut seg = seg_arc.lock().expect("segment lock poisoned");
    let port = seg.port_state_mut();
    // Owner identity + resolution (immutable reads, scoped).
    let (generation, slots) = {
        let arrays = port.slot_banks();
        let generation = if arrays.is_valid(station) {
            arrays
                .generation(station.idx())
                .filter(|g| u16::from(*g) == depot.material_station_generation)
        } else {
            None
        }?;
        let slots = arrays
            .config(station)
            .and_then(|c| resolve_bill_slots(c, bill))?;
        (generation, slots)
    };
    // Checked reserves, unwound as a unit on the first short line.
    let mut reserved: Vec<(SlotId, u16)> = Vec::with_capacity(bill.len());
    let arrays = port.slot_banks_mut();
    for (&(_, qty), &slot) in bill.iter().zip(&slots) {
        let ok = arrays
            .slot_bank(station)
            .and_then(|s| s.available_to_supply(slot.idx()))
            .unwrap_or(0)
            >= qty
            && arrays
                .slot_bank_mut(station)
                .is_some_and(|s| s.reserve_outgoing(slot.idx(), qty));
        if !ok {
            for &(pslot, pqty) in &reserved {
                arrays.release_outgoing_reservation(station, pslot, pqty);
            }
            return None;
        }
        reserved.push((slot, qty));
    }
    // All reserved — enqueue the pickups and stamp the routing lines.
    let mut lines = Vec::with_capacity(bill.len());
    for ((&(item, qty), &slot), &correlation) in bill.iter().zip(&slots).zip(correlations) {
        port.enqueue_effect(
            pickup_tick,
            EnqueuedEffect {
                correlation,
                effect: CoreEffect::PortWithdraw {
                    port: CorePort {
                        segment: mseg,
                        port: PortId {
                            bank: station,
                            slot,
                        },
                    },
                    bank_generation: generation,
                    item,
                    qty,
                },
            },
        );
        lines.push(MaterialLine { correlation, slot });
    }
    // `reserved_outgoing` is client-visible (`SlotInfo`) — the
    // logistics reserve marks the station dirty, so this one does too.
    seg.mark_slot_banks_dirty_batch(&[station]);
    Some(lines)
}

/// Ensures `gens[idx]` is a valid slot by zero-extending the Vec if needed.
///
/// Generational sidecars must be at least as long as the highest live id for
/// their container; rkyv-restored snapshots can have shorter sidecars when the
/// snapshot was produced on an older schema.
fn grow_generations_to_fit(gens: &mut Vec<u16>, idx: usize) {
    if gens.len() <= idx {
        gens.resize(idx + 1, 0);
    }
}

// =============================================================================
// active_flights render registry
// =============================================================================

/// Universe-level render-only entry tracking one in-flight drone.
///
/// Populated locally on receipt of a [`FlightInfo`] broadcast (server
/// or client) and updated as cancellations / conversions arrive
/// through the [`CancelOp`] apply path. Read by renderers via
/// [`SpatialSim::active_flights`] / [`SpatialSim::flight`].
///
/// Auto-cleaned past `flight.return_tick + small_margin` by the
/// universe's per-tick maintenance pass — once a flight has returned,
/// the per-segment apply path has already mutated authoritative
/// state, so the render entry has nothing left to advertise.
///
/// Not part of the determinism oracle: the parent
/// [`SpatialSim::active_flights`] field rides the `SpatialSnapshot` SAVE
/// (so a restored server keeps its bounce-react lookup) but is
/// dropped from `state_hash` via `SpatialSnapshot::into_hashable`, so
/// render-only state stays out of every `state_hash` / `world_state_hash`.
/// After a resync it is also re-populated organically as the next tick's
/// [`FlightInfo`] broadcasts arrive.
///
/// rkyv derives so the universe-context resync payload can
/// ship a projection of in-flight drones to a newly-connected client
/// — see `SpatialUniverseContext::active_flights_projection` in
/// `factory-drone` and the per-world filter on
/// `SpatialWorldBundle::active_flights_touching_world`.
#[derive(Debug, Clone, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct ActiveFlight {
    /// Original [`FlightInfo`] broadcast that opened this entry.
    /// Renderers read coordinates / item type / quantity from here;
    /// `dispatch_tick` / `dst_arrival_tick` / `return_tick` drive
    /// interpolation along the leg.
    pub flight: FlightInfo,
    /// Current lifecycle status. Mutates from [`FlightStatus::Active`]
    /// when a [`CancelOp`] applies.
    pub status: FlightStatus,
}

/// Renderer-visible lifecycle of a flight in [`ActiveFlight`].
///
/// Mirrors the disposition matrix in
/// [`crate::messages::FlightDisposition`]:
///
/// * `Active` — flight in progress per the original `FlightInfo` ticks.
/// * `ConvertedReturning { new_return_tick }` — owner→destination
///   path was cut (dst removed mid-Outbound). Drone is returning home
///   empty along the original outbound travel time.
/// * `Cancelled` — owner removed mid-Outbound; drone never arrives
///   home. Renderer typically fades out the trail.
/// * `DeliveryComplete` — owner removed mid-Returning; cargo was
///   already delivered. Renderer can collapse the trail at the
///   destination.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub enum FlightStatus {
    /// Flight is proceeding per the original `FlightInfo` schedule.
    Active,
    /// Mid-Outbound conversion: drone returns home empty at the
    /// adjusted tick.
    ConvertedReturning {
        /// Tick at which the converted drone arrives back at `src`.
        /// Replaces the original `return_tick` for renderer
        /// interpolation.
        new_return_tick: Ticks,
    },
    /// Owner-killed mid-Outbound: cargo lost, drone never returns.
    Cancelled,
    /// Owner-killed mid-Returning: cargo already delivered.
    DeliveryComplete,
}

/// Universe-level render-only entry tracking one in-motion **construction**
/// drone — the construction analog of [`ActiveFlight`], keyed
/// `(WorldId, FlightId)` in [`SpatialSim::active_construction_flights`].
///
/// Populated at each rendering peer's own construction-event apply seam with
/// **zero new wire data** ([`crate::ConstructionEvent::GhostDispatched`]
/// already carries the `origin` + the three absolute ticks): the server
/// decider dispatch / `mirror_apply_ghost_dispatched` open it `Outbound`; the
/// shared pickup-bounce abort / cancel recall flip it `Returning` with an
/// early turn-around; a depot teardown marks it `Terminated`. The arrival
/// flip is schedule-derived — a physically-returning-after-arrival drone
/// stays `Outbound`, its return leg drawn from the ticks. Auto-cleaned past
/// `return_tick + ACTIVE_FLIGHT_RENDER_MARGIN`.
///
/// Not part of the determinism oracle: the parent registry is omitted from
/// `SpatialSnapshot` (hence from `state_hash` / `world_state_hash` / save /
/// wire), exactly like [`SpatialSim::active_flights`]. The render-projection
/// contract lives in `docs/claude/overlay.md`; the interpolation helper is
/// `factory_client::construction_flight_position_at`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConstructionFlightRenderEntry {
    /// The ghost this flight builds.
    pub ghost_id: GhostId,
    /// The launching depot's coordinates (the trip's home endpoint).
    pub origin: GlobalPosition,
    /// The ghost's build coordinates (the trip's far endpoint).
    pub dest: GlobalPosition,
    /// Tick the drone left the depot.
    pub dispatch_tick: Ticks,
    /// Tick the drone reaches the ghost (the born-config commit fires).
    pub arrival_tick: Ticks,
    /// Tick the drone returns to the depot — re-stamped to the symmetric
    /// turn-around on an early `Returning` flip.
    pub return_tick: Ticks,
    /// Render lifecycle disposition.
    pub status: ConstructionFlightRenderStatus,
}

impl ConstructionFlightRenderEntry {
    /// A freshly-dispatched entry on its normal there-and-back schedule.
    fn outbound(
        ghost_id: GhostId,
        origin: GlobalPosition,
        dest: GlobalPosition,
        dispatch_tick: Ticks,
        arrival_tick: Ticks,
        return_tick: Ticks,
    ) -> Self {
        Self {
            ghost_id,
            origin,
            dest,
            dispatch_tick,
            arrival_tick,
            return_tick,
            status: ConstructionFlightRenderStatus::Outbound,
        }
    }
}

/// Renderer-visible lifecycle of a [`ConstructionFlightRenderEntry`].
///
/// * `Outbound` — on the dispatched there-and-back schedule (the
///   `dispatch`/`arrival`/`return` ticks encode both legs; the arrival flip
///   is schedule-derived, so a drone returning after a *normal* arrival is
///   still `Outbound`).
/// * `Returning` — turned around **early** (a pickup-bounce abort or a cancel
///   recall); `return_tick` was re-stamped to the symmetric turn-around and
///   the drone retraces from the turn point.
/// * `Terminated` — the depot was torn down mid-flight (the "vanish");
///   the embedder collapses the trail from its own last-drawn state (a
///   purely-visual fly-home is declined — no schedule data backs it).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConstructionFlightRenderStatus {
    /// On the normal dispatched schedule.
    Outbound,
    /// Turned around early (abort / recall).
    Returning,
    /// Depot torn down mid-flight.
    Terminated,
}

/// A server-only supplier-endpoint reconfiguration lock the player-mutation
/// accept-gate honors. Stored on [`SpatialSim`] keyed
/// `(StationRef, SlotId, ScheduledMutationHandle)`: the `(station,
/// slot)` prefix scopes the gate (the lookup is by supplier endpoint), the
/// handle suffix lets two reconfigs coexist on one slot and lets
/// cancel / apply-fail cleanup remove exactly one. The gate treats the lock
/// as open while `apply_at_tick` (`A`) `> current_tick`; the struct stores
/// only `A` — there is no stored `lock_start`/`lock_end`.
///
/// NOT hashed / serialized / resynced (excluded from `spatial_snapshot` /
/// `state_hash` by construction, like `last_outputs` / `scheduler_worker`, NOT
/// the serialized `pending_outputs`): the scheduler is server-only, so the
/// lock's EFFECT (suppressed flights) already rides the emitted wire flight
/// set that client mirrors replay — no client/hash plumbing is needed.
#[derive(Debug, Clone, Copy)]
struct ReconfigLock {
    /// The tick the scheduled reconfiguration applies (`A`).
    apply_at_tick: Ticks,
}

/// One hand-off to the persistent scheduler worker. Owns
/// everything the scheduler pass reads: the frozen per-segment
/// `collected` snapshot, `Arc` clones of the network list (the worker
/// owns `DroneNetwork` state from hand-off to join — the documented
/// ownership contract on [`SpatialSim::drone_networks_iter`]), the two
/// split clocks (see [`SpatialSim::run_drone_networks_with_pending`]),
/// the delay, and a clone of the transport-cost registry (small config
/// struct; cloned per hand-off — revisit as `Arc` only if profiling
/// objects).
struct SchedulerJob {
    collected: CollectedPending,
    networks: Vec<(DroneNetworkId, Arc<Mutex<DroneNetwork>>)>,
    enqueue_tick: Ticks,
    decide_tick: Ticks,
    delay: Ticks,
    registry: TransportCostConfigRegistry,
}

/// The persistent SpatialSim-owned scheduler worker thread.
/// Lazily spawned on the first server-mode hand-off (client mirrors
/// never spawn it); parked on channel `recv` between jobs — the same
/// persistent-thread shape as core's `ThreadPool` workers, but NOT a
/// `SimulationPool` worker (the pool is broadcast-barrier: the segment
/// wave needs every worker, so a long-running scheduler cannot squat
/// on one).
///
/// Channel ends: `mpsc::Sender` is `Send + Sync`, so it sits bare in
/// an `Option` (`Drop` takes it to close the channel before joining).
/// `mpsc::Receiver` is `!Sync`, so it keeps a `Mutex` wrapper —
/// **load-bearing for `Sync`**: `SpatialSim` is contained by
/// `NetworkedClient` / `ListenHost` / `DedicatedServer`, which all
/// carry compile-time `Send + Sync` assertions. All access is via
/// `&mut self` hooks, so the lock is uncontended.
struct SchedulerWorker {
    tx: Option<mpsc::Sender<SchedulerJob>>,
    rx: Mutex<mpsc::Receiver<NetworkOutputs>>,
    handle: Option<JoinHandle<()>>,
}

impl Drop for SchedulerWorker {
    fn drop(&mut self) {
        // Take + drop the sender → the worker's `recv` loop observes
        // the channel close and exits → join. The worker is always
        // joined (result received) before `tick()` returns, so no job
        // is in flight here; a defensively-finishing job's `send`
        // failing is harmless (the worker breaks out either way). The
        // join result is deliberately discarded — re-raising a worker
        // panic from a destructor would double-panic during unwind;
        // the live propagation path is
        // `SpatialSim::propagate_scheduler_worker_panic`.
        self.tx.take();
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

/// The external spatial/drone subsystem driver. Owns the drone/spatial
/// runtime state layered on top of [`Universe`].
///
/// Constructed paired with a [`Universe`] by the embedder (server: the
/// `SpatialSim::new()` scheduler-running variant; client mirror:
/// [`SpatialSim::new_client_mirror`]). [`SpatialSim::tick`] drives one
/// tick by invoking `core`'s `pub` phase seams in the pinned
/// interleave; `core` never calls back into `SpatialSim`.
pub struct SpatialSim {
    /// Drone networks indexed by `DroneNetworkId`. **DenseMap with
    /// freelist reuse**. Allocation goes through
    /// `DroneNetAlloc` which wraps `DenseMap::allocate` and bumps
    /// `drone_network_generations[idx]` on reuse. [`Self::remove_drone_network`]
    /// frees slots (the `RemoveDroneNetwork` wire arm), so the free list is
    /// live: iteration must go by real id, never by dense index.
    drone_networks:
        factory_core::utils::dense_map::DenseMap<DroneNetworkId, Arc<Mutex<DroneNetwork>>>,
    /// Per-slot generation sidecar for `DroneNetworkId`. See
    /// `power_network_generations` for the access pattern.
    drone_network_generations: Vec<u16>,
    /// Cached mapping of drone network ID → transport cost config ID.
    /// Updated on network add / config change / remove, avoiding per-tick
    /// mutex locks. Kept in strict OCCUPANCY lockstep with `drone_networks`
    /// (same keys always); its capacity/free-set is NOT normalized at the
    /// install seams — only ever `insert`/`get`/`remove`, never allocated
    /// from. Allocating from this map would need the same
    /// `grow_capacity_to` normalization `drone_networks` gets.
    network_config_ids:
        factory_core::utils::dense_map::DenseMap<DroneNetworkId, TransportCostConfigId>,
    /// Per-segment scheduler-facing spatial state
    /// (`SegmentSpatialState` = `drone_queues` + `pending_requests`),
    /// kept off core `Segment` so the serialized `Segment` is
    /// drone-free.
    ///
    /// **`BTreeMap`, not `DenseMap`**: `SegmentId` is a composite
    /// `{index, generation}` and does **not** implement `DenseId`.
    segment_spatial: BTreeMap<SegmentId, Mutex<SegmentSpatialState>>,
    /// Registry of transport cost configurations for drone networks.
    transport_cost_registry: TransportCostConfigRegistry,
    /// Wire-propagation budget for drone-flight events, in
    /// ticks. Floor 1.
    drone_pipeline_delay: Ticks,
    /// Single-tick buffer of mutation-driven `CancelOp` entries awaiting
    /// emission (station-removal cleanup); drained at the end of
    /// [`Self::tick`] into `NetworkOutputs.demand_expirations`.
    pending_drone_demand_expirations: Vec<CancelOp>,
    /// Pending [`CancelOp`] applies, keyed by the
    /// `apply_at_tick` they were stamped with.
    pending_demand_expired_applies: BTreeMap<Ticks, Vec<CancelOp>>,
    /// Registry of currently in-flight drones, keyed by
    /// [`CoreCorrelationId`](factory_core::port::effect::CoreCorrelationId)
    /// (`== FlightInfo.request_id`, globally unique per flight — NOT the former
    /// `(network_id, flight_id)`, whose network-local `FlightId` would let a
    /// re-minted network's first flights collide with a still-flying old-network
    /// row after `RemoveDroneNetwork`/re-add).
    ///
    /// **Not "render-only" in the load-bearing sense.** On the **server** it is
    /// the live correlation→flight lookup the mid-flight bounce reactions read
    /// (`react_to_withdraw_bounces` / `react_to_deposit_bounces` recover the
    /// demander + deliver tick from it) — scrubbing a still-flying row would skip
    /// the bounce sweep and let the paired `PortDeposit` fabricate cargo, so
    /// `remove_drone_network` deliberately does NOT scrub it. It rides the
    /// `SpatialSnapshot` SAVE too, so a server restored mid-flight keeps that
    /// lookup instead of phantom-depositing a straddling flight's cargo
    ///. "Render-only" is true only in the hash sense: it is dropped
    /// from `state_hash` (via `SpatialSnapshot::into_hashable`) and never enters
    /// `world_state_hash` / the wire checksum, so it stays out of every
    /// determinism hash (re-populated organically from the next tick's
    /// `FlightInfo` broadcasts after a resync). On a **mirror** it genuinely is
    /// render-only (the bounce reacts are server-only). Entries self-remove at
    /// each peer's own `Return` / cancel / margin-sweep.
    active_flights: BTreeMap<CoreCorrelationId, ActiveFlight>,
    /// Monotonic render-only publish cursor for [`Self::active_flights`],
    /// bumped on every registry mutation (upsert / status flip / remove /
    /// margin-sweep / resync REPLACE). A client's Phase-2 render publish
    /// compares this against its last-published value and rebuilds the
    /// services-resident flight projection only on change — publish is
    /// event-paced, not tick-paced (interpolation carries motion between
    /// events). Render-only, exactly like `active_flights`: omitted from
    /// `spatial_snapshot` (hence from `state_hash` / `world_state_hash` /
    /// `to_save_bytes` / every wire projection), so it never perturbs the
    /// determinism oracle. The render-projection contract lives in
    /// `docs/claude/overlay.md`.
    flights_render_generation: u64,
    /// Render-only registry of in-motion construction-drone flights,
    /// keyed `(WorldId, FlightId)` (FlightId is per-world). The
    /// construction analog of [`Self::active_flights`], populated at each
    /// peer's own construction-event apply seam. `BTreeMap` for a stable
    /// render iteration order frame-to-frame. Omitted from `spatial_snapshot`
    /// (render-only, out of the determinism oracle), exactly like
    /// `active_flights`.
    active_construction_flights: BTreeMap<(WorldId, FlightId), ConstructionFlightRenderEntry>,
    /// Monotonic render-only publish cursor for
    /// [`Self::active_construction_flights`] — the construction analog of
    /// [`Self::flights_render_generation`] (same omission + wrapping-compare
    /// contract).
    construction_render_generation: u64,
    /// Per-segment monotonic render-only publish cursors for each segment's
    /// ghost SoA (ghost projection). A client's Phase-2 render
    /// publish rebuilds an observed segment's ghost bucket only when its
    /// cursor moved — per-segment granularity (a blueprint-paste segment
    /// republishes alone, a 1000-ghost segment doesn't re-clone on unrelated
    /// segments' changes). Lives here on `SpatialSim`, **not** on the
    /// wholesale-replaced [`SegmentSpatialState`](crate::segment_spatial_state::SegmentSpatialState):
    /// a per-segment field there would reset to its `Skip` default on a
    /// resync install and could collide with the client's last-published
    /// cursor (observe-empty-then-resync-adds-ghosts → no rebuild). Keeping
    /// the counters on the persistent `SpatialSim` makes them monotonic
    /// across a resync (the install bump is always `>` any prior published
    /// value). Plain-omitted from `spatial_snapshot` like the two counters
    /// above. Absent ≡ 0 (no ghost activity in that segment yet).
    ghost_render_generations: BTreeMap<SegmentId, u64>,
    /// `true` when this driver mirrors an authoritative server. When
    /// set, [`Self::tick`] skips the scheduler entirely (clients receive
    /// authoritative drone outputs on the wire).
    is_client_mirror: bool,
    /// **Non-projected transient scratch.**
    /// This driver tick's drone [`NetworkOutputs`], assigned (overwrite)
    /// in [`Addon::pre_core`](crate::composition::Addon::pre_core) (the
    /// decide/enqueue step) and drained by
    /// [`Self::take_outputs`] — the public output-recovery path when
    /// `SpatialSim` is composed under
    /// [`CompositionDriver`](crate::composition::CompositionDriver)
    /// directly (or via [`Self::tick`], which wraps run+take).
    ///
    /// It behaves like a per-tick local: it never crosses a tick
    /// boundary
    /// (taken before `CompositionDriver::run` returns) and is **not**
    /// read by `spatial_snapshot()` / any `SpatialSnapshot` /
    /// `SaveBlob` / resync projection, so it is excluded by
    /// construction from `state_hash` / `to_save_bytes` / the wire —
    /// `SpatialSim` is not `#[derive(Archive)]`; the hash/save path is
    /// the hand-written `spatial_snapshot(core)` projection.
    last_outputs: NetworkOutputs,
    /// The pipelined scheduler's decided-but-not-yet-enqueued
    /// outputs: the worker's result for the job handed off
    /// during the previous tick, stashed at the `post_core` join and
    /// taken by the next tick's `pre_core` enqueue. **Serialized** as
    /// `SpatialSnapshot.pending_scheduler_outputs` (canonical server
    /// state — a restored server resumes the pipeline from here);
    /// covered by `state_hash` / `to_save_bytes` via the
    /// `spatial_snapshot` projection, and verified EXCLUDED from
    /// `world_state_hash` (per-segment repr only). Always `None` on a
    /// client mirror (no worker, no scheduler).
    pending_outputs: Option<NetworkOutputs>,
    /// The persistent scheduler worker. Lazily spawned on the
    /// first server-mode hand-off; `None` forever on client mirrors.
    /// Runtime-only (never serialized — `SpatialSim`'s save path is the
    /// hand-written `spatial_snapshot` projection, so exclusion is by
    /// construction).
    scheduler_worker: Option<SchedulerWorker>,
    /// `true` between `pre_core`'s hand-off and `post_core`'s
    /// join: exactly one job is on the worker's channel. The `post_core`
    /// tail joins (blocking `recv`) iff set. Never `true` across a tick
    /// boundary — the worker is always joined before `tick()` returns
    /// (so saves never have an in-flight job). Runtime-only.
    scheduler_job_in_flight: bool,
    /// Server-only supplier-endpoint reconfiguration locks, keyed
    /// `(StationRef, SlotId, ScheduledMutationHandle)`. Installed at
    /// schedule-accept ([`Self::install_reconfig_lock`]); lazy-pruned at the
    /// `pre_core` hand-off ([`Self::prune_closed_reconfig_locks`]); removed by
    /// handle on cancel ([`Self::remove_reconfig_locks_for_handle`]) and per
    /// station on station removal ([`Self::consume_structural`]). Read by the
    /// player-mutation accept-gate
    /// ([`Self::station_slot_reconfig_pending`] /
    /// [`Self::station_reconfig_pending`]); the drone scheduler does not read
    /// this store (a mid-flight supplier retype is caught by the
    /// withdraw-bounce backstop, not suppressed ahead of time). Apply
    /// (success OR failure) needs
    /// no explicit hook: by the reconfig's apply tick the lazy-prune has
    /// already dropped the lock (its window has passed).
    ///
    /// **Runtime-only, never serialized** (excluded from `spatial_snapshot` /
    /// `state_hash` / `to_save_bytes` / resync by construction, like
    /// `last_outputs` / `scheduler_worker`): the accept-gate is a
    /// server-only decision whose result rides the wire as the batch's
    /// `reconfig_rejected` skip-set, so the lock store itself needs no
    /// client/hash plumbing. Always empty on a client mirror (no scheduler, no
    /// installs).
    reconfig_locks: BTreeMap<(SlotBankRef, SlotId, ScheduledMutationHandle), ReconfigLock>,
    /// **Non-projected transient scratch** (carrier, server side).
    /// This tick's gathered capacity batch (`all_capacity_updates` from
    /// `sync_capacity_and_swap`), stashed for the per-client wire carrier and
    /// drained by [`Self::take_capacity_updates`] after `tick()`. Like
    /// `last_outputs`: never crosses a tick boundary, excluded by construction
    /// from `spatial_snapshot` / `state_hash` / `to_save_bytes` / the wire.
    /// Only populated on the server (`!is_client_mirror`); empty on a mirror.
    last_capacity_updates: Vec<CapacityUpdate>,
    /// **Non-projected transient scratch** (carrier, client/mirror
    /// side). Wire-carried capacity updates stashed by
    /// [`Self::ingest_wire_capacity`] before a paired `tick()`, drained into
    /// the local gather inside `sync_capacity_and_swap` (`local ⧺ wire`
    /// scatter) and cleared there. Excluded from snapshot/hash/save by
    /// construction (same rationale as `last_outputs`). Empty on the server.
    pending_wire_capacity: Vec<CapacityUpdate>,
    /// **Non-projected transient scratch** (eviction carrier, server
    /// side). Suppliers removed this tick (recorded in [`Self::consume_structural`]),
    /// stashed for the per-client wire eviction channel and drained by
    /// [`Self::take_supplier_evictions`] after `tick()`. The removal dual of
    /// `last_capacity_updates`: lets a client that does not hold a removed
    /// supplier's world drop the carrier-fed phantom. Same non-projected
    /// lifecycle as `last_capacity_updates` (never crosses a tick boundary,
    /// excluded from snapshot/hash/save/wire by construction). Only populated on
    /// the server (`!is_client_mirror`); empty on a mirror.
    last_supplier_evictions: Vec<SlotBankRef>,
    /// **Non-projected transient scratch** (eviction carrier,
    /// client/mirror side). Wire-carried supplier evictions stashed by
    /// [`Self::ingest_wire_evictions`] before a paired `tick()`, applied to the
    /// per-segment supplier caches inside `pre_core` and cleared there.
    /// Excluded from snapshot/hash/save by construction. Empty on the server.
    pending_wire_evictions: Vec<SlotBankRef>,
    /// **Non-projected transient scratch** (cargo-bounce carrier, server
    /// side). This tick's PUSH carry-home redirects decided by the deposit-bounce
    /// react in `post_core`; stashed for the per-client
    /// `DroneSegmentOutputs.bounced_redeposits` wire carrier and drained by
    /// [`Self::take_bounced_redeposits`] after `tick()`. Same non-projected
    /// lifecycle as `last_capacity_updates` (never crosses a tick boundary,
    /// excluded from snapshot/hash/save/wire by construction). Only populated on
    /// the server (`!is_client_mirror`); empty on a mirror (which applies the
    /// wire op instead of reacting to its own `deposit_bounces` log).
    last_bounced_redeposits: Vec<BouncedRedeposit>,
    /// **Non-projected transient staging** (carry-home, server
    /// side). Carry-home redirects **composed** at the **between-tick** removal
    /// cleanup ([`Self::cleanup_drone_network_for_removed_station`]) — when a
    /// `Converted` PUSH flight with cargo aboard has its far demander removed —
    /// but NOT yet enqueued. `react_to_deposit_bounces` (every server tick,
    /// `post_core`) drains this, merges it with the tick's retype
    /// redirects, sorts the combined set by `correlation`, and then does the
    /// local `apply_bounced_redeposit` enqueue **and** the broadcast in that
    /// one sorted order — so the carry-home's local enqueue matches the wire
    /// order on both peers, and sits in the exact post-flights lockstep
    /// position of a redirect. The drain empties this buffer every server
    /// tick, so it shares `last_bounced_redeposits`'s reset-each-tick
    /// invariant and never leaks across a tick boundary. Excluded from
    /// snapshot/hash/save/wire by construction (the redirect's *effect* rides
    /// the core `effect_apply_queue` save once enqueued; a peer that misses the
    /// broadcast reconverges via resync). Empty on a mirror (the carry-home is
    /// server-only; the mirror enqueues the wire op at ingest).
    pending_carry_home: Vec<BouncedRedeposit>,
    /// **Non-projected transient scratch** (cargo-drop carrier,
    /// server side). This tick's observational cargo-drop notifications: the
    /// deposit-bounce drops (PULL bounce / PUSH re-bounce, decided by the
    /// `post_core` react) MERGED with the station-removal drops (A/C/G,
    /// staged in `pending_cargo_dropped` and drained here), sorted by
    /// `correlation`. Stashed for the per-client `SpatialTick.cargo_dropped`
    /// wire carrier and drained by [`Self::take_cargo_dropped`] after `tick()`.
    /// Same non-projected lifecycle as `last_capacity_updates`. Only populated
    /// on the server; empty on a mirror.
    last_cargo_dropped: Vec<CargoDropped>,
    /// **Non-projected transient staging** (cargo-drop, server
    /// side). Observational `CargoDropped`s decided OUTSIDE `post_core` — the
    /// between-tick removal cleanup ([`Self::cleanup_drone_network_for_removed_station`],
    /// OwnerKilledReturning C/G) and the pre_core cancel apply
    /// ([`Self::cancel`], OwnerKilledOutbound A). `react_to_deposit_bounces`
    /// (every server tick, `post_core`) drains this, merges it with the tick's
    /// deposit-bounce drops, sorts by `correlation`, and assigns
    /// `last_cargo_dropped` — so the three producers accumulate deterministically
    /// into one sorted wire vector without clobbering, and the staging shares
    /// `last_cargo_dropped`'s reset-each-tick invariant (never leaks across a
    /// tick boundary). Server-only (the drop is server-authoritative,
    /// wire-delivered); empty on a mirror.
    pending_cargo_dropped: Vec<CargoDropped>,
    /// **Non-projected transient scratch** (withdraw-bounce carrier,
    /// server side). This tick's withdraw-bounce sweeps decided by the
    /// withdraw-bounce react in `post_core`; stashed for the per-client
    /// `DroneSegmentOutputs.withdraw_sweeps` wire carrier and drained by
    /// [`Self::take_withdraw_sweeps`] after `tick()`. Same non-projected lifecycle
    /// as `last_capacity_updates`. Only populated on the server; empty on a mirror
    /// (which applies the wire op rather than reacting to its own log).
    last_withdraw_sweeps: Vec<WithdrawBounceSweep>,
    /// Cross-segment construction-request (ghost) state: the
    /// per-world build queue + construction-drone pool. Per-ghost rows
    /// live per-segment on [`SegmentSpatialState`]'s `GhostArrays`.
    /// Canonical, replicated state — rides `spatial_snapshot` /
    /// `state_hash` / `to_save_bytes`, the resync carriers, and the
    /// per-world checksum (bucketed by owning world).
    construction: ConstructionSubsystem,
    /// **Server-only request buffer**: server-origin ghost
    /// placements enqueued by [`Self::request_ghost_placement`], drained
    /// by the construction decider at the next `pre_core`. Transient —
    /// excluded from `spatial_snapshot` / `state_hash` / the wire by
    /// construction (same rationale as `last_outputs`); always empty on a
    /// client mirror (placement is server-decided; mirrors learn it via
    /// the broadcast [`ConstructionEvent::GhostPlaced`]).
    pending_ghost_placements: Vec<PendingGhostPlacement>,
    /// **Non-projected transient scratch**: this driver
    /// tick's construction decisions (placements + build-completions),
    /// assigned by the decider in `pre_core` and drained by
    /// [`Self::take_construction_outputs`] — the server bridge's
    /// output-recovery path (the `last_outputs` / `take_outputs` pattern).
    /// Never crosses a tick boundary; excluded from `spatial_snapshot` /
    /// `state_hash` / `to_save_bytes` / the wire by construction. Empty on
    /// a client mirror.
    last_construction_outputs: ConstructionOutputs,
    /// **Server-only transient scratch**: born-config `Add`s to
    /// cancel this tick — a `CancelGhost` on a `Building` ghost whose `Add` has
    /// not yet applied (`apply_at_tick < add_apply_tick`) requests the bridge to
    /// `cancel_scheduled` the `Add` (the cancel-of-committed-`Add`). The
    /// `apply_wire_ghost_batch` cancel arm pushes here (server-only, gated
    /// `!is_client_mirror` — clients learn the `Add`-drop from the broadcast
    /// `Cancelled`); the bridge drains it via [`Self::take_add_cancel_requests`]
    /// after `CompositionDriver::run`. Like `last_construction_outputs` it never
    /// crosses a tick boundary and is excluded from snapshot / hash / wire. It is
    /// NOT reset by `pre_core` (the push happens in the pre-tick ghost apply,
    /// before `pre_core`, and the bridge drains it post-run).
    pending_add_cancels: Vec<ScheduledMutationHandle>,
    /// **Both-peers transient scratch**: this tick's due construction power
    /// drains, composed by the ungated `pre_core` flight advance (one per
    /// arrival, from the flight's stamped `reserved_energy` + the depot row —
    /// replicated inputs only) and drained by the **embedder** via
    /// [`Self::take_due_construction_power_drains`] at the post-wave pre-hash
    /// position (server: the construction bridge; client: the
    /// construction-event ingest), where it applies each against the
    /// segment buffer under its lock. Never crosses a tick boundary (the
    /// embedder contract — debug-asserted empty at `pre_core`); excluded from
    /// snapshot / hash / save / wire by construction (the drains are
    /// re-derivable: an `Outbound` flight implies its future drain).
    pending_power_drains: Vec<ConstructionPowerDrain>,
    /// **Server-only** construction power-reservation ledger: per-world sum
    /// of the stamped `reserved_energy` of every `Outbound` construction
    /// flight. The dispatch gate reads `charge − ledger ≥ cost` so
    /// not-yet-drained trips can't be double-spent; reserved at dispatch,
    /// released at the synchronous arrival drain / turn-around / depot
    /// removal. Transient (never hashed/saved/wired — clients don't
    /// dispatch); **rebuilt from the durable flights on snapshot install**
    /// ([`Self::rebuild_construction_power_ledger`]), which is why the stamp
    /// lives on the hashed flight row.
    construction_power_ledger: BTreeMap<WorldId, CompactEnergy>,
    /// **Server-only** logistics trip-energy ledger:
    /// `(owner segment, power buffer) -> correlation -> (drain apply
    /// tick, amount)` — one entry per committed, not-yet-applied
    /// `PowerBufferDrain`. The flight-commit gate
    /// (`enqueue_outputs` Pass 1) reads `charge(live) − Σ entries ≥
    /// trip cost` so charge already committed to an earlier flight
    /// can't be double-spent before its drain applies. Entries drop
    /// at: commit rollback (outgoing-cargo failure, Pass 1.6),
    /// cancel-recall of a still-queued drain (the cancel sweep), and
    /// the `pre_core` sweep retiring **strictly-past** entries
    /// (`apply_at < now` — a due drain applies at the wave head of
    /// its own tick, after that tick's `pre_core`; retiring at
    /// `apply_at <= now` would expose one tick of still-undrained
    /// charge to same-tick commit gates; the ≤1-tick overlap in the
    /// other direction double-counts conservatively — a marginal
    /// commit may abort, never over-commit). Transient (never
    /// hashed/saved/wired — mirrors hold an empty map); **rebuilt from
    /// the stamped flight rows on snapshot install**
    /// ([`Self::rebuild_power_drain_ledger`]) — never from the live,
    /// mutable `power_source` link.
    power_drain_ledger:
        BTreeMap<(SegmentId, PowerBufferId), BTreeMap<RequestId, (Ticks, CompactEnergy)>>,
}

impl SpatialSim {
    /// Creates a server-mode spatial driver (empty maps;
    /// `drone_pipeline_delay: 1`; scheduler runs). Pair with
    /// `Universe::new*` (server, non-mirror).
    pub fn new() -> Self {
        Self {
            drone_networks: factory_core::utils::dense_map::DenseMap::new(),
            drone_network_generations: Vec::new(),
            network_config_ids: factory_core::utils::dense_map::DenseMap::new(),
            segment_spatial: BTreeMap::new(),
            transport_cost_registry: TransportCostConfigRegistry::new(),
            drone_pipeline_delay: crate::policy::DEFAULT_DRONE_PIPELINE_DELAY,
            pending_drone_demand_expirations: Vec::new(),
            pending_demand_expired_applies: BTreeMap::new(),
            active_flights: BTreeMap::new(),
            flights_render_generation: 0,
            active_construction_flights: BTreeMap::new(),
            construction_render_generation: 0,
            ghost_render_generations: BTreeMap::new(),
            is_client_mirror: false,
            last_outputs: NetworkOutputs::default(),
            pending_outputs: None,
            scheduler_worker: None,
            scheduler_job_in_flight: false,
            reconfig_locks: BTreeMap::new(),
            last_capacity_updates: Vec::new(),
            pending_wire_capacity: Vec::new(),
            last_supplier_evictions: Vec::new(),
            pending_wire_evictions: Vec::new(),
            construction: ConstructionSubsystem::new(),
            pending_ghost_placements: Vec::new(),
            last_construction_outputs: ConstructionOutputs::default(),
            pending_add_cancels: Vec::new(),
            pending_power_drains: Vec::new(),
            construction_power_ledger: BTreeMap::new(),
            power_drain_ledger: BTreeMap::new(),
            last_bounced_redeposits: Vec::new(),
            pending_carry_home: Vec::new(),
            last_cargo_dropped: Vec::new(),
            pending_cargo_dropped: Vec::new(),
            last_withdraw_sweeps: Vec::new(),
        }
    }

    /// Creates a server-mode spatial driver with an explicit
    /// `drone_pipeline_delay` (clamped to `1..=MAX_DRONE_PIPELINE_DELAY`
    /// via [`clamp_drone_pipeline_delay`](crate::policy::clamp_drone_pipeline_delay)).
    /// Otherwise identical to [`Self::new`].
    ///
    /// **Restart-only config.** There is no runtime setter for the
    /// pipeline delay; it changes only through a snapshot /
    /// universe-context restore (which re-clamps the wire-supplied value
    /// at ingress; see [`Self::apply_spatial_snapshot`]). The lock-install
    /// lead-time floor (`min_apply_latency ≥ drone_pipeline_delay + 2`)
    /// is asserted at every server/spatial pairing, including
    /// every `ServerView::new` on the server side (the tick/apply choke
    /// point), so a delay raised by such a restore is caught before the
    /// next scheduled mutation could apply with insufficient drain lead.
    pub fn with_pipeline_delay(delay: Ticks) -> Self {
        Self {
            drone_pipeline_delay: crate::policy::clamp_drone_pipeline_delay(delay),
            ..Self::new()
        }
    }

    /// Creates a client-mirror spatial driver: identical to
    /// [`Self::new`] except the scheduler does not run. Pair with
    /// `Universe::new_client*`.
    pub fn new_client_mirror() -> Self {
        Self {
            is_client_mirror: true,
            ..Self::new()
        }
    }

    /// Client mirror (see [`Self::new_client_mirror`]) with an explicit
    /// construction-time `drone_pipeline_delay` (clamped). A live mirror
    /// normally inherits the server's delay via
    /// [`Self::apply_spatial_universe_context`]; this seeds it for a
    /// standalone mirror that is driven without a resync.
    pub fn new_client_mirror_with_pipeline_delay(delay: Ticks) -> Self {
        Self {
            is_client_mirror: true,
            ..Self::with_pipeline_delay(delay)
        }
    }

    /// Returns `true` if this driver is a client-side mirror (no
    /// drone-network scheduler advance).
    pub fn is_client_mirror(&self) -> bool {
        self.is_client_mirror
    }

    /// Takes this driver tick's drone [`NetworkOutputs`] (flight
    /// events + cancels). The public
    /// output-recovery path for embedders that compose `SpatialSim`
    /// with their own [`Addon`](crate::composition::Addon) under
    /// [`CompositionDriver::run`](crate::composition::CompositionDriver::run)
    /// directly:
    ///
    /// ```ignore
    /// CompositionDriver::run(core, &mut [&mut spatial, &mut my_addon]);
    /// let drone_outputs = spatial.take_outputs(); // == SpatialSim::tick's return
    /// ```
    ///
    /// (Slice order is illustrative — the substrate effect lane is
    /// slice-order-independent: core drains it at the wave head, after
    /// every addon's `pre_core` (see the `composition` module
    /// doc, "The in-wave apply contract"). Output recovery is
    /// order-independent too.)
    ///
    /// [`Self::tick`] is exactly `run([self]); take_outputs()`. Call
    /// once per driver tick, immediately after `run`; returns
    /// [`NetworkOutputs::default`] if called twice or before any `run`.
    /// Byte-identity-neutral — a `mem::take` of the non-projected
    /// `last_outputs` scratch (see the field doc).
    pub fn take_outputs(&mut self) -> NetworkOutputs {
        std::mem::take(&mut self.last_outputs)
    }

    /// Takes this tick's gathered supplier-capacity batch (carrier).
    /// The server calls this after `tick()` to build the per-client
    /// `SpatialTick.capacity_updates` complement filter. `mem::take` of the
    /// non-projected `last_capacity_updates` scratch — empty on a mirror and
    /// if called twice. See the field doc.
    pub fn take_capacity_updates(&mut self) -> Vec<CapacityUpdate> {
        std::mem::take(&mut self.last_capacity_updates)
    }

    /// Stashes wire-carried capacity updates (carrier) for the NEXT
    /// `tick()` to merge into its local gather (`local ⧺ wire`) inside
    /// `sync_capacity_and_swap`. Client/mirror ingress only; call before the
    /// paired `tick()`. Overwrites any un-consumed stash (one carrier per
    /// tick by the wire's replay gate).
    pub fn ingest_wire_capacity(&mut self, updates: Vec<CapacityUpdate>) {
        self.pending_wire_capacity = updates;
    }

    /// Takes this tick's removed-supplier set (eviction carrier). The
    /// server calls this after `tick()` to build the per-client
    /// `SpatialTick.evicted_suppliers` complement filter (the removal dual of
    /// [`Self::take_capacity_updates`]). `mem::take` of the non-projected
    /// `last_supplier_evictions` scratch — empty on a mirror and if called
    /// twice. See the field doc.
    pub fn take_supplier_evictions(&mut self) -> Vec<SlotBankRef> {
        std::mem::take(&mut self.last_supplier_evictions)
    }

    /// Takes this tick's PUSH carry-home redirects (cargo-bounce carrier).
    /// The server calls this after `tick()` to build the per-client
    /// `DroneSegmentOutputs.bounced_redeposits` wire payload (bucketed by
    /// `origin_seg`'s world). `mem::take` of the non-projected
    /// `last_bounced_redeposits` scratch — empty on a mirror and if called twice.
    /// See the field doc.
    pub fn take_bounced_redeposits(&mut self) -> Vec<BouncedRedeposit> {
        std::mem::take(&mut self.last_bounced_redeposits)
    }

    /// Takes this tick's observational cargo-drop notifications (re-type +
    /// station-removal, merged). The server calls this after `tick()` to
    /// build the per-client `SpatialTick.cargo_dropped` wire payload (bucketed
    /// by the owner station's world). `mem::take` of the non-projected
    /// `last_cargo_dropped` scratch — empty on a mirror and if called twice.
    /// See the field doc.
    pub fn take_cargo_dropped(&mut self) -> Vec<CargoDropped> {
        std::mem::take(&mut self.last_cargo_dropped)
    }

    /// Takes this tick's withdraw-bounce sweeps (carrier). The server
    /// calls this after `tick()` to build the per-client
    /// `DroneSegmentOutputs.withdraw_sweeps` wire payload (bucketed by
    /// `demander_seg`'s world). `mem::take` of the non-projected
    /// `last_withdraw_sweeps` scratch — empty on a mirror and if called twice.
    pub fn take_withdraw_sweeps(&mut self) -> Vec<WithdrawBounceSweep> {
        std::mem::take(&mut self.last_withdraw_sweeps)
    }

    /// Stashes wire-carried supplier evictions (eviction carrier) for
    /// the NEXT `tick()` to apply before its run. Client/mirror ingress only;
    /// call before the paired `tick()`. Overwrites any un-consumed stash (one
    /// carrier per tick by the wire's replay gate).
    pub fn ingest_wire_evictions(&mut self, evicted: Vec<SlotBankRef>) {
        self.pending_wire_evictions = evicted;
    }

    /// The set of drone networks with a **live member station** on each
    /// WORLD's segments (carrier filter input): every segment's
    /// `station_index` member networks folded by its owning world. The server
    /// gates the per-client capacity carrier on this — an update ships to a
    /// client only if a held world of that client has a live member of the
    /// update's network (i.e. the client has a demander that the supplier
    /// could feed).
    pub fn world_member_networks(
        &self,
        core: &Universe,
    ) -> BTreeMap<WorldId, BTreeSet<DroneNetworkId>> {
        let mut out: BTreeMap<WorldId, BTreeSet<DroneNetworkId>> = BTreeMap::new();
        for (seg_id, spatial) in &self.segment_spatial {
            let Some(world) = core.world_for_segment(*seg_id) else {
                continue;
            };
            let members = spatial
                .lock()
                .expect("spatial lock poisoned")
                .station_index()
                .member_networks();
            if !members.is_empty() {
                out.entry(world).or_default().extend(members);
            }
        }
        out
    }
}

impl Default for SpatialSim {
    fn default() -> Self {
        Self::new()
    }
}

// =============================================================================
// Drone-network API
// =============================================================================

impl SpatialSim {
    /// Adds a drone network with the given transport cost config and returns its ID.
    ///
    /// Allocates via `DroneNetAlloc`, which wraps
    /// `DenseMap::allocate` and bumps `drone_network_generations` on slot
    /// reuse. Keeps `network_config_ids` in strict lockstep.
    ///
    /// **Foot-gun:** boot / single-player fixture only. Mid-session
    /// in networked mode a new network for a mid-session-added world's logistics
    /// must ride the scheduled `SpatialUniverseOp::AddDroneNetwork`
    /// (read-after-apply id — query after `apply_at_tick`) or every mirror
    /// diverges (no channel announces the new `DroneNetworkId`).
    pub fn add_drone_network_with_config(
        &mut self,
        transport_cost_config_id: TransportCostConfigId,
    ) -> DroneNetworkId {
        let mut alloc = crate::network::DroneNetAlloc::new(
            &mut self.drone_networks,
            &mut self.drone_network_generations,
        );
        let network = DroneNetwork::new(DroneNetworkId(0), transport_cost_config_id);
        let id = alloc.allocate(network);
        self.network_config_ids.insert(id, transport_cost_config_id);
        // Backfill the coord registry from stations already
        // committed for this network. The `SlotBankSpec`'s `seed.network_id` is a
        // deferred reference — stations may be added before their network
        // exists (the network resolves by id at tick time), so register-at-
        // add alone would miss them. One-time O(stations) walk at creation.
        self.backfill_station_coords(id);
        id
    }

    /// Seeds the new network `id`'s coord registry with the construction-
    /// static coordinates of every already-committed station that names it
    /// (the deferred-network ordering; see
    /// [`Self::add_drone_network_with_config`]). Gathers under each
    /// segment's spatial lock, then writes once under the network lock — no
    /// lock-order entanglement. Stations added AFTER this point are
    /// registered by the station-add mirror instead.
    fn backfill_station_coords(&mut self, id: DroneNetworkId) {
        let mut entries: Vec<(SlotBankRef, GlobalPosition)> = Vec::new();
        for (seg_id, spatial_mutex) in self.segment_spatial.iter() {
            let spatial = spatial_mutex.lock().expect("spatial lock poisoned");
            let index = spatial.station_index();
            for i in 0..index.len() {
                let sid = SlotBankId::new(i as u16);
                if index.network_id(sid) == id {
                    entries.push((
                        SlotBankRef {
                            segment: *seg_id,
                            local: sid,
                        },
                        index.coordinates(sid),
                    ));
                }
            }
        }
        if entries.is_empty() {
            return;
        }
        if let Some(net_arc) = self.drone_networks.get(id) {
            let mut net = net_arc.lock().expect("drone network lock poisoned");
            for (station, coords) in entries {
                net.register_station_coords(station, coords);
            }
        }
    }

    /// Adds a drone network with a default transport cost config.
    ///
    /// Registers a default `TransportCostConfig` in the registry and creates
    /// a network referencing it. Convenient for tests and simple setups.
    ///
    /// **Foot-gun:** boot / single-player fixture only — this
    /// no-arg convenience gets **no wire op** (it composes two registry+network
    /// mutations). Mid-session in networked mode, game logic composes a
    /// scheduled `SpatialUniverseOp::AddTransportCostConfig` → (after it applies)
    /// `SpatialUniverseOp::AddDroneNetwork` under the read-after-apply
    /// discipline; a direct call desyncs every mirror.
    pub fn add_drone_network(&mut self) -> DroneNetworkId {
        let config_id = self
            .transport_cost_registry
            .add(TransportCostConfig::default());
        self.add_drone_network_with_config(config_id)
    }

    /// Returns the number of drone networks.
    pub fn drone_network_count(&self) -> usize {
        self.drone_networks.len()
    }

    /// Read-only view of the per-slot `DroneNetworkId` generation
    /// sidecar. `pub` for the `drone_network_sidecar` integration
    /// tests (`factory-drone/tests`), which assert generation bumps
    /// directly.
    pub fn drone_network_generations(&self) -> &[u16] {
        &self.drone_network_generations
    }

    /// Number of entries in the `network_config_ids` lockstep cache.
    /// `pub` for the `universe_context` round-trip assertions
    /// (`factory-drone/tests`).
    pub fn network_config_count(&self) -> usize {
        self.network_config_ids.len()
    }

    /// Iterates `(DroneNetworkId, &Arc<Mutex<DroneNetwork>>)` over every
    /// drone network in `DroneNetworkId` order. Iteration order is stable
    /// across thread counts (DenseMap is index-keyed) — required for
    /// determinism when projecting in-flight cargo for client broadcast.
    ///
    /// **Ownership contract (the scheduler pipeline).** During
    /// `tick()` / `CompositionDriver::run` the persistent scheduler
    /// worker owns `DroneNetwork` state from the `pre_core` hand-off to
    /// the `post_core` barrier. A pre-cloned `Arc<Mutex<DroneNetwork>>`
    /// escaped through this iterator must not be **accessed at all —
    /// reads included — for the full `tick()` duration**: holding the
    /// lock risks deadlock against the worker, and even a post-barrier
    /// read observes the transient enqueue-tick clock
    /// ([`DroneNetwork::current_tick`] = N+1 while core is still at N).
    /// Production embedders never touch networks mid-tick (the driver
    /// holds `&mut SpatialSim` for the whole `tick()`); addon hooks
    /// must not lock these either. Same doc-contract posture as the
    /// channel-ownership contracts; compile-time sealing is deferred
    /// until a second addon is concrete.
    pub fn drone_networks_iter(
        &self,
    ) -> impl Iterator<Item = (DroneNetworkId, &Arc<Mutex<DroneNetwork>>)> + '_ {
        debug_assert!(
            !self.scheduler_job_in_flight,
            "drone_networks_iter while a scheduler job is in flight — the scheduler \
             worker owns DroneNetwork state from the pre_core hand-off to the \
             post_core barrier (see the ownership contract above)"
        );
        self.drone_networks.iter()
    }

    /// Validates an external `DroneNetworkId` against the per-slot
    /// generation sidecar in `drone_network_generations` — the wire-ABA
    /// generation gate for `SpatialUniverseOp::{SetDroneNetworkTransportCostConfig,
    /// RemoveDroneNetwork}`.
    ///
    /// `NotFound` covers a freed slot (post-`RemoveDroneNetwork`);
    /// `Mismatch` covers a remove→re-add that re-minted the slot with a bumped
    /// generation while a stale op still names the old occupant. Both are
    /// no-op-warn verdicts at the apply arm.
    ///
    /// Calls the `pub` core seam
    /// [`factory_core::world::check_dense_map_generation`] cross-crate.
    //
    // `pub`: consumed by the `drone_network_sidecar` integration tests
    // (`factory-drone/tests`).
    pub fn validate_drone_network_ref(
        &self,
        id: DroneNetworkId,
        claimed_generation: u16,
    ) -> Result<(), factory_core::world::StaleRefError<DroneNetworkId>> {
        factory_core::world::check_dense_map_generation(
            &self.drone_networks,
            &self.drone_network_generations,
            id,
            id,
            claimed_generation,
        )
    }

    // =========================================================================
    // active_flights render registry
    // =========================================================================

    /// Iterates every currently active flight in deterministic
    /// [`CoreCorrelationId`] (`request_id`) order — the registry's key
    /// (was `(network_id, flight_id)`).
    ///
    /// Render-only; the per-segment apply queue and the
    /// authoritative `flight_arrays` on each network drive simulation
    /// state. See [`ActiveFlight`] for what each entry carries and
    /// [`FlightStatus`] for lifecycle states.
    pub fn active_flights(&self) -> impl Iterator<Item = &ActiveFlight> + '_ {
        self.active_flights.values()
    }

    /// The current render-only publish cursor for [`Self::active_flights`].
    /// Bumped on every registry mutation; a client's render projection
    /// stores the value it last published from and rebuilds the projection
    /// only when this differs (event-paced publish). Monotonic (wrapping)
    /// — compare for inequality, never ordering. Render-only: never hashed,
    /// saved, or shipped on the wire.
    pub fn flights_render_generation(&self) -> u64 {
        self.flights_render_generation
    }

    /// The cross-segment construction-request (ghost) subsystem state:
    /// per-world build queue + construction-drone pool. Read
    /// access for the server's per-world resync bundle producer
    /// (`build_spatial_world_bundle`).
    pub fn construction(&self) -> &ConstructionSubsystem {
        &self.construction
    }

    /// Places `world`'s construction depot — the apply seam for the
    /// spatial-tier [`GhostOp::PlaceConstructionDepot`](crate::mutation::GhostOp),
    /// called from the shared `apply_wire_ghost_batch` on **both** peers
    /// (replicated, lockstep; the caller has already validated the segment,
    /// the buffer ref + generation, and one-depot-per-world — this returns
    /// `false` on an occupied world as defense in depth).
    pub fn place_construction_depot(&mut self, world: WorldId, depot: ConstructionDepot) -> bool {
        self.construction.place_depot(world, depot)
    }

    /// Removes `world`'s construction depot — the apply seam for the
    /// spatial-tier [`GhostOp::RemoveConstructionDepot`](crate::mutation::GhostOp),
    /// on **both** peers. Delegates to the shared crate-private
    /// `teardown_depot` body (drop the depot + its flights, requeue live
    /// `Outbound` ghosts, settle the server ledger). Returns `false` when
    /// the world has no depot (surfaced as a per-op failure).
    pub fn remove_construction_depot(&mut self, core: &Universe, world: WorldId) -> bool {
        self.teardown_depot(core, world)
    }

    /// The world's construction depot, or `None` — the validation read for
    /// the depot ops + the dispatch-gate tests.
    pub fn construction_depot(&self, world: WorldId) -> Option<ConstructionDepot> {
        self.construction.world_depot(world)
    }

    /// Sets `world`'s construction [`TransportCostConfig`] — the apply seam
    /// for the spatial-tier
    /// [`GhostOp::SetConstructionTransportCost`](crate::mutation::GhostOp)
    /// config op, on **both** peers (replicated, lockstep). Affects only
    /// future dispatches (in-flight trips keep their stamped energy +
    /// absolute ticks).
    pub fn set_construction_transport_cost(&mut self, world: WorldId, config: TransportCostConfig) {
        self.construction
            .set_construction_transport_cost(world, config);
    }

    /// Takes this tick's due construction power drains — one per flight
    /// arrival, composed by the both-peers `pre_core` advance. The
    /// **embedder** drains this at its post-wave pre-hash position (server:
    /// the construction bridge; client: the construction-event ingest) and
    /// applies each against the segment buffer via
    /// `segment_arc(d.segment) → power_buffer_arrays_mut()
    /// .drain_checked(d.buffer, d.buffer_generation, d.amount)`, then calls
    /// [`Self::settle_construction_power_drains`] with the same slice. Both
    /// peers apply the identical drains at the identical boundary-relative
    /// position, so the hashed buffer charge converges — no wire op.
    pub fn take_due_construction_power_drains(&mut self) -> Vec<ConstructionPowerDrain> {
        std::mem::take(&mut self.pending_power_drains)
    }

    /// Settles the server-only power ledger for just-applied arrival drains
    /// (releases each drain's reservation). Call with the slice returned by
    /// [`Self::take_due_construction_power_drains`] after applying it. A
    /// no-op on a client mirror (its ledger is always empty), so embedder
    /// code is uniform.
    pub fn settle_construction_power_drains(&mut self, drains: &[ConstructionPowerDrain]) {
        for d in drains {
            self.release_construction_power(d.world, d.amount);
        }
    }

    /// Rebuilds the server-only construction power ledger from the durable
    /// flights: per world, Σ of the stamped `reserved_energy` over `Outbound`
    /// flights (a `Returning` flight's trip already settled — drained at
    /// arrival or released at turn-around). Called after a snapshot install
    /// replaces `self.construction` wholesale; nothing else is needed because
    /// the synchronous drain leaves **nothing pending across a boundary** (a
    /// drain either applied with its tick or is still implied by an
    /// `Outbound` flight — which this re-reserves).
    fn rebuild_construction_power_ledger(&mut self) {
        self.construction_power_ledger.clear();
        if self.is_client_mirror {
            return;
        }
        for (world, _) in self.construction.depot_worlds() {
            let flights = self.construction.world_construction_flights(world);
            let mut reserved: CompactEnergy = 0;
            for flight in flights.active_flight_ids() {
                if flights.state(flight) == Some(ConstructionFlightState::Outbound)
                    && let Some(energy) = flights.reserved_energy(flight)
                {
                    reserved = reserved.saturating_add(energy);
                }
            }
            if reserved > 0 {
                self.construction_power_ledger.insert(world, reserved);
            }
        }
    }

    /// Outstanding committed-but-not-yet-applied trip energy against one
    /// power buffer: Σ over the buffer's
    /// [`Self::power_drain_ledger`] entries, widened to `u64` so the sum
    /// cannot overflow the commit gate's comparison.
    fn power_ledger_outstanding(&self, segment: SegmentId, buffer: PowerBufferId) -> u64 {
        self.power_drain_ledger
            .get(&(segment, buffer))
            .map(|entries| entries.values().map(|&(_, amount)| amount as u64).sum())
            .unwrap_or(0)
    }

    /// Drops one flight's ledger entry (commit rollback or cancel-recall
    /// of a still-queued drain). No-op if absent — mirrors hold an empty
    /// ledger, and a fired drain's entry may already have been retired
    /// by the `pre_core` sweep.
    fn power_ledger_remove(
        &mut self,
        segment: SegmentId,
        buffer: PowerBufferId,
        correlation: RequestId,
    ) {
        if let Some(entries) = self.power_drain_ledger.get_mut(&(segment, buffer)) {
            entries.remove(&correlation);
            if entries.is_empty() {
                self.power_drain_ledger.remove(&(segment, buffer));
            }
        }
    }

    /// Retires **strictly-past** ledger entries (`apply_at < now`): their
    /// drains applied at their own tick's wave head, so the committed
    /// energy is now reflected in the live charge and must stop being
    /// double-counted. Runs every `pre_core`, BEFORE `enqueue_outputs`'
    /// commit gates read the ledger. Keeping `apply_at == now` entries
    /// one extra tick (they apply at THIS tick's wave head, after this
    /// `pre_core`) double-counts conservatively — a marginal same-tick
    /// commit may abort, never over-commit.
    fn sweep_power_drain_ledger(&mut self, now: Ticks) {
        self.power_drain_ledger.retain(|_, entries| {
            entries.retain(|_, &mut (apply_at, _)| !factory_types::tick_is_after(now, apply_at));
            !entries.is_empty()
        });
    }

    /// Rebuilds the server-only logistics trip-energy ledger from the
    /// stamped flight rows: every active `Outbound` flight with a
    /// non-`NONE` `power_source` stamp re-enters the ledger.
    /// **Never consults the live `power_source` link** (mutable since
    /// commit; the stamp is the authority). May transiently include a
    /// strictly-past stamp (an `Outbound` flight whose drain already
    /// fired) — the `pre_core` sweep retires those before any commit
    /// gate reads the ledger, so the over-reservation never outlives
    /// one boundary and errs conservative. Called after a snapshot
    /// install replaces `drone_networks` wholesale; client-mirror no-op
    /// (mirrors never commit, their ledger stays empty).
    fn rebuild_power_drain_ledger(&mut self) {
        self.power_drain_ledger.clear();
        if self.is_client_mirror {
            return;
        }
        let mut rebuilt: BTreeMap<
            (SegmentId, PowerBufferId),
            BTreeMap<RequestId, (Ticks, CompactEnergy)>,
        > = BTreeMap::new();
        for (_, network_arc) in self.drone_networks.iter() {
            let network = network_arc.lock().expect("drone network lock poisoned");
            for (correlation, segment, buffer, amount, dispatch_tick) in
                network.power_ledger_entries()
            {
                rebuilt
                    .entry((segment, buffer))
                    .or_default()
                    .insert(correlation, (dispatch_tick, amount));
            }
        }
        self.power_drain_ledger = rebuilt;
    }

    /// Sets `world`'s construction-drone fleet size — the apply seam for the
    /// spatial-tier [`GhostOp::SetConstructionCapacity`](crate::mutation::GhostOp)
    /// config op, called from the shared `apply_wire_ghost_batch`
    /// on **both** server and every client mirror (replicated, lockstep).
    /// Sets the depot pool's `total`, preserving `in_flight`. Returns
    /// `false` when the world has **no depot** (capacity is a depot
    /// property) — surfaced as a per-op failure at the apply.
    #[must_use]
    pub fn set_construction_capacity(&mut self, world: WorldId, count: u16) -> bool {
        self.construction.set_construction_capacity(world, count)
    }

    /// Sets `world`'s construction **build time** in ticks — the apply seam for
    /// the spatial-tier [`GhostOp::SetConstructionBuildTime`](crate::mutation::GhostOp)
    /// config op, called from the shared `apply_wire_ghost_batch` on
    /// **both** server and every client mirror (replicated, lockstep). `0` clears
    /// the entry (absent ≡ `0`).
    pub fn set_construction_build_time(&mut self, world: WorldId, ticks: Ticks) {
        self.construction.set_construction_build_time(world, ticks);
    }

    /// Enqueues a server-origin ghost placement. The
    /// construction decider drains it at the next `pre_core`, allocating
    /// the [`GhostId`], pushing the per-segment
    /// [`GhostArrays`](crate::construction::GhostArrays) row, adding
    /// it to the world's build queue, and emitting a
    /// [`ConstructionEvent::GhostPlaced`] for the server bridge to
    /// broadcast.
    ///
    /// **Server-only** (a no-op + debug-assert on a client mirror; mirrors
    /// learn placements from the broadcast). For the server-origin ghost path the ghost is stored in
    /// and built into `segment` (target == originating segment).
    /// Client-origin placement with wire-ingress validation is a separate path.
    pub fn request_ghost_placement(
        &mut self,
        world: WorldId,
        segment: SegmentId,
        spec: GhostSpec,
        coords: GlobalPosition,
    ) {
        if self.is_client_mirror {
            debug_assert!(false, "request_ghost_placement called on a client mirror");
            return;
        }
        self.pending_ghost_placements.push(PendingGhostPlacement {
            world,
            segment,
            spec,
            coords,
        });
    }

    /// The construction decider, run once per tick from
    /// `pre_core` on the **server only**, *after* the both-peers
    /// [`Self::advance_construction_flights`] (so a drone returning this tick is
    /// free to dispatch this tick): (1) drains buffered placement requests —
    /// allocating each ghost row + build-queue entry and a `GhostPlaced` event;
    /// (2) **dispatches** construction drones — per world ascending, while the
    /// pool has a free drone and the queue is non-empty, flies the first
    /// (smallest-[`GhostId`]) ghost (push an `Outbound` flight, `in_flight++`,
    /// drop the queue entry, flip the ghost `Intent → Construction { flight }`)
    /// and emits a `GhostDispatched` event. **Appends** its decisions to
    /// `last_construction_outputs` (reset at `pre_core`, alongside the advance's
    /// commits) for the bridge to recover via
    /// [`Self::take_construction_outputs`].
    ///
    /// Reads the pre-increment `core.current_tick()` (the §3.4 clock — the tick
    /// being processed). The hashed effects (row push, queue insert/remove,
    /// flight push, pool `in_flight++`, ghost-state flip) are replayed
    /// byte-identically on client mirrors via the broadcast
    /// `GhostPlaced` / `GhostDispatched`; the dispatch *decision* (which ghost,
    /// the absolute ticks) is server-only.
    fn run_construction_decider(&mut self, core: &Universe) {
        debug_assert!(
            !self.is_client_mirror,
            "construction decider must not run on a client mirror"
        );

        // (1) Drain placement requests: allocate the row + queue entry and
        // emit the GhostPlaced event the bridge broadcasts.
        for placement in std::mem::take(&mut self.pending_ghost_placements) {
            let Some(arc) = self.segment_spatial.get(&placement.segment) else {
                // Segment tombstoned between request and drain — drop the
                // request (no row to place). The wire path surfaces this as a
                // wire-ingress rejection; for the server-origin path it is inert.
                continue;
            };
            let sequence = arc
                .lock()
                .expect("spatial lock poisoned")
                .ghosts_mut()
                .push(placement.spec.clone(), placement.coords, placement.segment);
            self.bump_ghost_render_generation(placement.segment);
            let ghost_id = GhostId::from_segment(placement.segment, sequence);
            self.construction.enqueue_build(placement.world, ghost_id);
            self.last_construction_outputs
                .placements
                .push(ConstructionEvent::GhostPlaced {
                    ghost_id,
                    world: placement.world,
                    spec: Box::new(placement.spec),
                    coords: placement.coords,
                    target_segment: placement.segment,
                });
        }

        // (2) Dispatch: per world ascending, a **skip-scan** over the queue —
        // depot- and power-gated per ghost. Reconcile already dropped
        // dead-segment (orphan) queue entries, so every queued ghost's row is
        // guaranteed live. A ghost whose trip the depot cannot power *this
        // tick* is skipped, not head-of-line-blocked: a permanently
        // unaffordable ghost (trip cost > buffer capacity) must not jam the
        // ghosts behind it, and the deferred materials gate reuses the same
        // scan shape. Deterministic: queue order is canonical ascending
        // `GhostId`, and the gate reads only replicated boundary state minus
        // the in-scan running reservation.
        let current = core.current_tick();
        for world in self.construction.worlds_with_build_queue() {
            // No depot ⇒ no dispatch (the queue accumulates).
            let Some(depot) = self.construction.world_depot(world) else {
                continue;
            };
            let mut available_drones = depot.pool.available();
            if available_drones == 0 {
                continue;
            }
            let cost_config = self.construction.world_transport_cost(world);
            // The power gate's budget: buffer charge minus what this world's
            // outstanding (not-yet-drained) trips already reserved. Charge is
            // hashed, replicated core state settled at the last boundary; the
            // ledger is the server-only reservation overlay. Dispatches
            // *within* this scan debit the running budget (two same-tick
            // dispatches cannot double-spend the same charge).
            let reserved = self
                .construction_power_ledger
                .get(&world)
                .copied()
                .unwrap_or(0);
            // Generation-gated segment read: a removed (or
            // removed-and-reused) buffer slot reads as 0 charge, so the
            // depot degrades to unpowered — only zero-energy trips pass —
            // instead of budgeting against an unrelated occupant. The
            // brief segment lock is dropped before the ghost scan below.
            let charge = core
                .segment_arc(depot.segment)
                .map(|arc| {
                    let seg = arc.lock().expect("segment lock poisoned");
                    let buffers = seg.power_buffer_arrays();
                    if buffers.generation_of(depot.power_buffer)
                        == Some(depot.power_buffer_generation)
                    {
                        buffers.charge(depot.power_buffer).unwrap_or(0)
                    } else {
                        0
                    }
                })
                .unwrap_or(0);
            let mut power_budget = charge.saturating_sub(reserved);
            // The material gate's in-scan running debits, per resolved slot:
            // two same-tick dispatches must not double-count one slot's
            // boundary availability (the materials analog of `power_budget`).
            let mut material_running: BTreeMap<SlotId, u32> = BTreeMap::new();
            for ghost in self.construction.world_build_queue(world).to_vec() {
                if available_drones == 0 {
                    break;
                }
                // The ghost's build destination (the trip's far endpoint) +
                // its material bill. Reconcile guarantees a live row for
                // every queued ghost.
                let row = self
                    .segment_spatial
                    .get(&ghost.originating_segment())
                    .and_then(|arc| {
                        let guard = arc.lock().expect("spatial lock poisoned");
                        let ghosts = guard.ghosts();
                        match (ghosts.coords(ghost.sequence), ghosts.spec(ghost.sequence)) {
                            (Some(coords), Some(spec)) => Some((coords, spec.materials.clone())),
                            _ => None,
                        }
                    });
                let Some((dest, materials)) = row else {
                    debug_assert!(
                        false,
                        "queued ghost {ghost:?} must have a live row — reconcile drops \
                         orphans before dispatch"
                    );
                    continue;
                };
                let cost =
                    cost_config.cost_for_distance(TransportDistance::between(&depot.coords, &dest));
                if cost.is_impossible() {
                    // Unreachable under the current metric (both endpoints
                    // share the world), but a future metric may say
                    // "unroutable" — skip deterministically, never dispatch.
                    continue;
                }
                if cost.energy_cost > power_budget {
                    // Not affordable this tick — skip; the buffer keeps
                    // charging, the ghost stays queued in order.
                    continue;
                }
                if !construction_material_gate(core, &depot, &materials, &mut material_running) {
                    // The bill is not coverable this tick (or the depot has
                    // no live material link / a line has no matching typed
                    // demand slot) — skip, never head-of-line-block; the
                    // ghost stays queued in order and re-gates as the
                    // station restocks or the link/config changes.
                    continue;
                }
                let travel = cost.travel_ticks.max(MIN_CONSTRUCTION_TRAVEL_TICKS);
                let arrival = current.wrapping_add(travel);
                let return_tick = arrival.wrapping_add(travel);
                let flight = self
                    .construction
                    .dispatch_ghost(
                        world,
                        ghost,
                        current,
                        arrival,
                        return_tick,
                        cost.energy_cost,
                    )
                    .expect("gates checked: depot has a free drone and the ghost is queued");
                available_drones -= 1;
                power_budget -= cost.energy_cost;
                let ledger = self.construction_power_ledger.entry(world).or_insert(0);
                *ledger = ledger.saturating_add(cost.energy_cost);
                // Flip the ghost Intent → Construction { flight } on its segment.
                let set = self
                    .segment_spatial
                    .get(&ghost.originating_segment())
                    .map(|arc| {
                        arc.lock()
                            .expect("spatial lock poisoned")
                            .ghosts_mut()
                            .set_state(ghost.sequence, GhostState::Construction { flight })
                    })
                    .unwrap_or(false);
                debug_assert!(set, "coords read above proved the row live");
                // Ghost state Intent → Construction changed a rendered field
                //. Disjoint-field bump — `depot` borrows
                // `self.construction` across this scan.
                Self::bump_ghost_render_generation_in(
                    &mut self.ghost_render_generations,
                    ghost.originating_segment(),
                );
                self.last_construction_outputs.dispatches.push(
                    ConstructionEvent::GhostDispatched {
                        ghost_id: ghost,
                        world,
                        flight,
                        origin: depot.coords,
                        reserved_energy: cost.energy_cost,
                        dispatch_tick: current,
                        arrival_tick: arrival,
                        return_tick,
                        // Stamped by the post_core dispatch-material step
                        // (correlations are allocated post-wave, where both
                        // peers advance the hashed request-id counter at the
                        // same position) — empty until then, and for a
                        // bill-less ghost.
                        material_correlations: Vec::new(),
                    },
                );
                // Open the render-only construction-flight entry,
                // identical to `mirror_apply_ghost_dispatched`'s
                // `open_construction_flight_render`. Direct disjoint-field
                // writes rather than that `&mut self` helper: `depot` borrows
                // `self.construction` across this dispatch scan (the same
                // reason the ledger `entry(..)` above is inline).
                self.active_construction_flights.insert(
                    (world, flight),
                    ConstructionFlightRenderEntry::outbound(
                        ghost,
                        depot.coords,
                        dest,
                        current,
                        arrival,
                        return_tick,
                    ),
                );
                self.construction_render_generation =
                    self.construction_render_generation.wrapping_add(1);
            }
        }
    }

    /// Advances every world's in-flight construction flights, run
    /// once per tick from `pre_core` on **both** peers (ungated), *before* the
    /// server-only [`Self::run_construction_decider`] dispatch. The replicated
    /// state mutations — `Outbound → Returning` at `arrival_tick`, flight
    /// completion + pool `in_flight--` at `return_tick` — happen on every peer
    /// (the per-world checksum sees them identically); only the **commit
    /// emission** for an arrived flight is server-gated. Each arrival's
    /// born-config commit-request reads the ghost's **current** spec (so a
    /// configure-while-Outbound is honored), appended to
    /// `last_construction_outputs` for the bridge.
    ///
    /// Reads the pre-increment `core.current_tick()` (the §3.4 clock): a flight
    /// stamped `arrival_tick = A` flips + (server) emits its commit in the
    /// `pre_core` of the call at pre-increment `current == A`.
    fn advance_construction_flights(&mut self, core: &Universe) {
        // Cheap when there is no construction work (symmetric with
        // `reconcile_construction_orphans`): nothing to advance, no commits.
        if self.construction.is_empty() {
            return;
        }
        let current = core.current_tick();
        let arrived = self.construction.advance_flights(current);
        // Compose each arrival's power drain on BOTH peers, from replicated
        // inputs only (the flight's stamped energy + the depot row): the
        // embedder applies them against the core buffer at the post-wave
        // pre-hash position (`take_due_construction_power_drains`), the same
        // boundary-relative point on server and client, so the hashed charge
        // converges with no wire op. A missing depot can't happen (removal
        // drops its flights in the same replicated apply) — skip
        // deterministically if it somehow does.
        for arrival in &arrived {
            let Some(depot) = self.construction.world_depot(arrival.world) else {
                debug_assert!(
                    false,
                    "flight arrived in world {:?} with no depot — depot removal must drop \
                     its flights",
                    arrival.world
                );
                continue;
            };
            self.pending_power_drains.push(ConstructionPowerDrain {
                world: arrival.world,
                segment: depot.segment,
                buffer: depot.power_buffer,
                buffer_generation: depot.power_buffer_generation,
                amount: arrival.reserved_energy,
            });
        }
        if self.is_client_mirror {
            // Mirror: the state mutations above are the replicated effect; the
            // commit-request emission is server-only (mirrors never schedule the
            // born-config `Add`).
            return;
        }
        for ConstructionArrival { world, ghost, .. } in arrived {
            // Read the CURRENT born-config spec + target at arrival. A live row
            // is expected (the ghost is torn down only at the Add's apply, which
            // is post-arrival); an absent row (orphan teardown raced) skips the
            // commit — both peers reconcile segment removal identically.
            let row = self
                .segment_spatial
                .get(&ghost.originating_segment())
                .and_then(|arc| {
                    let guard = arc.lock().expect("spatial lock poisoned");
                    let ghosts = guard.ghosts();
                    match (
                        ghosts.spec(ghost.sequence),
                        ghosts.target_segment(ghost.sequence),
                    ) {
                        (Some(spec), Some(target)) => Some((spec.clone(), target)),
                        _ => None,
                    }
                });
            let Some((spec, target_segment)) = row else {
                continue;
            };
            self.last_construction_outputs
                .commits
                .push(ConstructionCommitRequest {
                    ghost_id: ghost,
                    world,
                    target_segment,
                    // The commit carries the born-config Add target only —
                    // the bill was consumed at pickup (the kit is aboard);
                    // the Add never touches the depot station.
                    spec: spec.target,
                });
        }
    }

    /// Drops orphaned construction entries whose originating segment was removed,
    /// run once per tick from `pre_core` on **both** peers
    /// (ungated) right after [`Self::reconcile_segment_spatial`]: dead-segment
    /// ghosts leave every build queue (else the dispatch loop could pick a
    /// vanished ghost and **stall**) and dead-segment in-flight flights are
    /// dropped, freeing the pool. Cheap when there is no construction work
    /// (early-out on an empty subsystem). Both peers apply the same replicated
    /// segment removal, so the cleanup is byte-identical.
    fn reconcile_construction_orphans(&mut self, core: &Universe) {
        if self.construction.is_empty() {
            return;
        }
        let now = core.current_tick();
        // Pass 1 — depot-segment death: the depot dies with its anchor
        // segment, with the same disposition as `RemoveConstructionDepot`
        // (drop the depot + its world's flights, requeue live `Outbound`
        // ghosts, release the server ledger). Runs before the ghost-orphan
        // pass so a doomed flight isn't pointlessly turned around first.
        for (world, depot_segment) in self.construction.depot_worlds() {
            if core.world_for_segment(depot_segment).is_none() {
                self.teardown_depot(core, world);
            }
        }
        // Pass 2 — ghost-segment death: queued ghosts drop out of the build
        // queue; a dead ghost's `Outbound` flight turns around (its pool slot
        // frees at landing). Released stamps settle the server ledger
        // (mirrors carry an empty ledger; the release is a no-op there), and
        // each turned flight's material lines resolve through the shared
        // recall shape: still-pending pickups sweep spec-free (slot + qty
        // ride the swept withdraw entries); an aboard kit needs the bill —
        // gone here by definition (the ghost row died with its segment), the
        // asserted segment-lifecycle corner (GH #204) inside
        // `resolve_recalled_flight_materials`.
        let turned = self
            .construction
            .reconcile_orphans(now, |seg| core.world_for_segment(seg).is_some());
        for t in turned {
            self.release_construction_power(t.world, t.energy);
            // Mirror the turn-around into the render entry: `reconcile_orphans`
            // re-stamped the sim row `Outbound → Returning` at the symmetric
            // turn. Without the same flip the render entry keeps drawing the
            // full there-and-back to the (now dead-segment) ghost until the
            // margin sweep at the ORIGINAL return — the staleness the recall
            // and material-step-abort flips both avoid. Best-effort: a no-op
            // if the entry is absent (e.g. a peer that never opened it).
            if let Some(new_return) = self.construction.flight_return_tick(t.world, t.flight) {
                self.set_construction_flight_render_returning(t.world, t.flight, new_return);
            }
            let lines = self.construction.flight_material_lines(t.world, t.flight);
            if lines.is_empty() {
                continue;
            }
            let bill = self
                .construction
                .flight_ghost(t.world, t.flight)
                .and_then(|g| self.ghost_materials(g));
            let return_tick = self
                .construction
                .flight_return_tick(t.world, t.flight)
                .unwrap_or(now);
            if let Some(depot) = self.construction.world_depot(t.world) {
                self.resolve_recalled_flight_materials(
                    core,
                    t.world,
                    bill.as_deref(),
                    &lines,
                    &depot,
                    now,
                    return_tick,
                );
            }
            self.construction
                .clear_flight_material_lines(t.world, t.flight);
        }
    }

    /// Removes `world`'s depot and resolves its in-flight construction
    /// flights (the shared body of the `RemoveConstructionDepot` apply and
    /// the depot-segment-death reconcile), on **both** peers: every flight is
    /// dropped with the depot (no home ⇒ no `Returning` stub), each live
    /// `Outbound` flight's ghost goes back to `Intent` + the build queue (it
    /// still wants building; it waits for a future depot), and the stamped
    /// energy of every `Outbound` flight settles the server-only ledger. A
    /// pure function of replicated state ⇒ byte-identical on every peer.
    /// Returns `false` if the world has no depot.
    pub(crate) fn teardown_depot(&mut self, core: &Universe, world: WorldId) -> bool {
        let Some((depot, orphans)) = self.construction.remove_depot(world) else {
            return false;
        };
        // Mark the world's render entries Terminated ("vanish"): the
        // depot's flights were just dropped from the SoA, so the renderer
        // collapses their trails. Entries ride the normal margin sweep.
        self.terminate_construction_flight_render(world);
        let now = core.current_tick();
        for orphan in orphans {
            if orphan.state != ConstructionFlightState::Outbound {
                // A `Returning` orphan's trip already resolved (energy
                // drained or released; material lines cleared at its own
                // abort/recall — any already-enqueued deposit-backs ride
                // the effect queue independently of the depot).
                continue;
            }
            self.release_construction_power(world, orphan.reserved_energy);
            // Material resolution (the recall shape): sweep still-pending
            // pickups, or deposit the aboard kit back at the material
            // station — which outlives the depot (the depot only LINKS an
            // embedder-created station). The flight row is already dropped
            // with the depot, so the would-be return is recomputed from the
            // orphan's dispatch stamp (the same symmetric flip a live
            // turn-around applies).
            if !orphan.material_lines.is_empty() {
                let elapsed = now.wrapping_sub(orphan.dispatch_tick);
                let return_tick = now.wrapping_add(elapsed);
                let bill = self.ghost_materials(orphan.ghost);
                self.resolve_recalled_flight_materials(
                    core,
                    world,
                    bill.as_deref(),
                    &orphan.material_lines,
                    &depot,
                    now,
                    return_tick,
                );
            }
            // Requeue the ghost iff its row is still live (its own segment
            // may have died in the same reconcile window).
            let ghost = orphan.ghost;
            if core
                .world_for_segment(ghost.originating_segment())
                .is_none()
            {
                continue;
            }
            let requeued = self
                .segment_spatial
                .get(&ghost.originating_segment())
                .map(|arc| {
                    arc.lock()
                        .expect("spatial lock poisoned")
                        .ghosts_mut()
                        .set_state(ghost.sequence, GhostState::Intent)
                })
                .unwrap_or(false);
            if requeued {
                self.construction.enqueue_build(world, ghost);
                self.bump_ghost_render_generation(ghost.originating_segment());
            }
        }
        true
    }

    /// Releases `amount` of `world`'s construction power reservation
    /// (arrival drain settled / turn-around / depot teardown). Server-only
    /// state — on a mirror the ledger is empty and this is a no-op.
    /// Saturating, and entry-dropping (an empty world entry leaves the map,
    /// keeping the transient ledger bounded by worlds with outstanding trips).
    fn release_construction_power(&mut self, world: WorldId, amount: CompactEnergy) {
        if let Some(reserved) = self.construction_power_ledger.get_mut(&world) {
            *reserved = reserved.saturating_sub(amount);
            if *reserved == 0 {
                self.construction_power_ledger.remove(&world);
            }
        }
    }

    /// Takes this tick's construction decisions. The server
    /// bridge calls this after `CompositionDriver::run` to broadcast the
    /// placements and schedule each born-config `Add`. `mem::take` of the
    /// non-projected `last_construction_outputs` scratch — empty on a
    /// mirror and if called twice. See the field doc.
    pub fn take_construction_outputs(&mut self) -> ConstructionOutputs {
        std::mem::take(&mut self.last_construction_outputs)
    }

    /// Requests that the server bridge `cancel_scheduled` the born-config `Add`
    /// under `add_handle` (cancel-of-committed-`Add`). Called from the
    /// shared `apply_wire_ghost_batch` cancel arm when a `CancelGhost` lands on a
    /// `Building` ghost whose `Add` has not yet applied. **Server-only** (gated
    /// `!is_client_mirror`): the server cancels the scheduled `Add` and broadcasts
    /// a tick-aligned `Cancelled`; clients drop the scheduled `Add` from that
    /// broadcast (they never reach the bridge). The ghost row teardown is done by
    /// the caller (`remove_ghost`, replicated on both peers).
    pub fn request_add_cancel(&mut self, add_handle: ScheduledMutationHandle) {
        if !self.is_client_mirror {
            self.pending_add_cancels.push(add_handle);
        }
    }

    /// Drains this tick's born-config-`Add` cancel requests. The
    /// server bridge calls this after `CompositionDriver::run` to `cancel_scheduled`
    /// each handle (a `mem::take` of the server-only `pending_add_cancels` scratch —
    /// empty on a mirror and if called twice; not reset by `pre_core`, so a
    /// pre-tick-apply push survives to the post-run bridge).
    pub fn take_add_cancel_requests(&mut self) -> Vec<ScheduledMutationHandle> {
        std::mem::take(&mut self.pending_add_cancels)
    }

    /// Mirror-side application of a broadcast
    /// [`ConstructionEvent::GhostPlaced`]: pushes the
    /// identical per-segment row + build-queue entry the server's decider
    /// produced. The deterministic free-list (both sides replay the same
    /// placement/teardown order) makes the resulting slot match
    /// `ghost_id.sequence` — debug-asserted as a lockstep cross-check.
    /// No-op if the originating segment is absent on this mirror.
    pub fn mirror_apply_ghost_placed(
        &mut self,
        ghost_id: GhostId,
        world: WorldId,
        spec: GhostSpec,
        coords: GlobalPosition,
        target_segment: SegmentId,
    ) {
        let Some(arc) = self.segment_spatial.get(&ghost_id.originating_segment()) else {
            return;
        };
        let sequence = arc
            .lock()
            .expect("spatial lock poisoned")
            .ghosts_mut()
            .push(spec, coords, target_segment);
        debug_assert_eq!(
            sequence, ghost_id.sequence,
            "mirror ghost slot {sequence} diverged from server-allocated {} \
             — the deterministic free-list desynced",
            ghost_id.sequence
        );
        self.bump_ghost_render_generation(ghost_id.originating_segment());
        self.construction.enqueue_build(world, ghost_id);
    }

    /// Mirror-side application of a broadcast
    /// [`ConstructionEvent::GhostDispatched`]: replays the server's
    /// pool-limited dispatch on a client mirror — pushes the identical
    /// `Outbound` construction flight (the deterministic free-list ⇒ the same
    /// `FlightId` slot, debug-asserted against the broadcast `flight`),
    /// increments the pool's `in_flight`, drops the ghost from the build queue,
    /// and flips the ghost `Intent → Construction { flight }`. The same
    /// replicated effect the server's decider produced, so the hashed
    /// construction state stays byte-identical. No-op on the ghost-row flip if
    /// the originating segment is absent on this mirror (the flight/pool/queue
    /// updates still apply — they are keyed by world, not segment).
    // The args mirror the broadcast `GhostDispatched` payload one-for-one
    // (minus the render-only `origin`); grouping them would diverge from
    // that 1:1 shape without aiding the caller.
    #[allow(clippy::too_many_arguments)]
    pub fn mirror_apply_ghost_dispatched(
        &mut self,
        ghost_id: GhostId,
        world: WorldId,
        flight: FlightId,
        reserved_energy: CompactEnergy,
        dispatch_tick: Ticks,
        arrival_tick: Ticks,
        return_tick: Ticks,
    ) {
        let mirror_flight = self.construction.dispatch_mirror(
            world,
            ghost_id,
            dispatch_tick,
            arrival_tick,
            return_tick,
            reserved_energy,
        );
        debug_assert_eq!(
            mirror_flight, flight,
            "mirror construction-flight slot {mirror_flight:?} diverged from \
             server-allocated {flight:?} — the deterministic free-list desynced"
        );
        if let Some(arc) = self.segment_spatial.get(&ghost_id.originating_segment()) {
            arc.lock()
                .expect("spatial lock poisoned")
                .ghosts_mut()
                .set_state(ghost_id.sequence, GhostState::Construction { flight });
        }
        self.bump_ghost_render_generation(ghost_id.originating_segment());
        // Open the render-only construction-flight entry, byte-identical
        // to the server decider's: `origin` reads the (replicated) depot coords
        // rather than the dropped wire `origin` (same value on every peer), and
        // `dest` reads the just-flipped ghost row's coords.
        let origin = self.construction.world_depot(world).map(|d| d.coords);
        let dest = self
            .segment_spatial
            .get(&ghost_id.originating_segment())
            .and_then(|arc| {
                arc.lock()
                    .ok()
                    .and_then(|g| g.ghosts().coords(ghost_id.sequence))
            });
        if let (Some(origin), Some(dest)) = (origin, dest) {
            self.open_construction_flight_render(
                world,
                flight,
                ConstructionFlightRenderEntry::outbound(
                    ghost_id,
                    origin,
                    dest,
                    dispatch_tick,
                    arrival_tick,
                    return_tick,
                ),
            );
        }
    }

    /// Allocates + stores a construction ghost on `segment`: the
    /// allocating sibling of [`Self::mirror_apply_ghost_placed`], called by the
    /// shared [`apply_wire_ghost_batch`](crate::mutation::apply_wire_ghost_batch)
    /// on **both** server and client at a client-origin placement's
    /// `apply_at_tick`. Pushes the [`GhostArrays`](crate::GhostArrays) row
    /// (deterministic free-list ⇒ byte-identical `GhostId` across peers),
    /// enqueues the ghost into `world`'s build queue, and returns the allocated
    /// `(GhostId, slot generation)`.
    ///
    /// **Seed-missing, not skip-missing**: unlike the
    /// mirror/teardown seams (which no-op on an absent `segment_spatial`
    /// entry, relying on the `pre_core` reconcile having run), this seam runs in
    /// the **pre-tick apply slot** — *before* this tick's reconcile — so it
    /// `entry(..).or_insert_with(seed)`s the segment's spatial state if absent.
    /// The caller (`apply_wire_ghost_batch`) has already validated the segment
    /// is live + in `world`, so seeding is safe and byte-identical on every peer.
    pub fn place_ghost(
        &mut self,
        world: WorldId,
        segment: SegmentId,
        spec: GhostSpec,
        coords: GlobalPosition,
    ) -> (GhostId, u16) {
        let (sequence, generation) = {
            let arc = self
                .segment_spatial
                .entry(segment)
                .or_insert_with(|| Mutex::new(Self::seed_segment_spatial_inner(segment)));
            // Exclusive `&mut` access (we own the entry) ⇒ no lock needed.
            let guard = arc.get_mut().expect("spatial lock poisoned");
            let ghosts = guard.ghosts_mut();
            let sequence = ghosts.push(spec, coords, segment);
            let generation = ghosts
                .generation(sequence)
                .expect("just-pushed ghost slot has a generation");
            (sequence, generation)
        };
        self.bump_ghost_render_generation(segment);
        let ghost_id = GhostId::from_segment(segment, sequence);
        self.construction.enqueue_build(world, ghost_id);
        (ghost_id, generation)
    }

    /// Tears down a construction ghost: removes its
    /// per-segment row and its build-queue entry. Called at the born-config
    /// `Add`'s apply tick on **both** server (the bridge, on a tracked
    /// `add_handle` applying) and client (handle-match) — the same op on
    /// both sides at the same tick, so the row + queue removal is lockstep
    /// (and the real entity from the `Add` appears the same tick → no
    /// flicker). Returns `true` if a live row was removed.
    ///
    /// Leaves the ghost's construction **flight** alone: at teardown the flight
    /// is already `Returning` (the build committed at arrival), so the drone
    /// keeps flying home and frees the pool at its `return_tick` via the
    /// both-peers per-tick flight advance — independent of the ghost row.
    pub fn remove_ghost(&mut self, core: &Universe, ghost_id: GhostId) -> bool {
        let segment = ghost_id.originating_segment();
        let removed = self
            .segment_spatial
            .get(&segment)
            .map(|arc| {
                arc.lock()
                    .expect("spatial lock poisoned")
                    .ghosts_mut()
                    .remove(ghost_id.sequence)
            })
            .unwrap_or(false);
        if removed {
            self.bump_ghost_render_generation(segment);
        }
        if let Some(world) = core.world_for_segment(segment) {
            self.construction.remove_build(world, ghost_id);
        }
        removed
    }

    /// Recalls a still-`Outbound` construction drone and drops its ghost
    /// (cancel-while-Outbound, **Option C — turn-around**): the flight flips
    /// `Returning` with the symmetric `return_tick = now + (now −
    /// dispatch_tick)` (the drone retraces the distance it covered; its pool
    /// slot frees at **landing** via the both-peers flight advance, so a
    /// cancel no longer insta-recycles the drone), the trip's stamped energy
    /// is released from the server ledger (reserved but never drained — the
    /// drain fires only at a true arrival), and the ghost row + build-queue
    /// entry are torn down. Called **only** from the `CancelGhost` apply arm —
    /// on both server and every client mirror at the cancel's `apply_at_tick`
    /// (the same op at the same tick, and `return_tick` a pure function of
    /// replicated flight state + that tick ⇒ byte-identical).
    ///
    /// **The flight-fate stays isolated to this one seam** (the G4b
    /// guardrail this swap cashes in). The recall is **wire-event-free**:
    /// every peer computes it from the replicated `CancelGhost` apply, so
    /// there is no `FlightRecalled` broadcast. The `Returning` flight
    /// outlives its ghost — the advance's completion never reads the ghost
    /// row (only `Outbound` arrivals do).
    pub fn recall_ghost_flight(&mut self, core: &Universe, ghost_id: GhostId, flight: FlightId) {
        // Precondition (the CancelGhost arm validates it before calling): an
        // Outbound flight building this ghost. Asserted — not assumed downstream —
        // so a caller that forgets the check fails loudly under sanity-check.
        debug_assert!(
            self.ghost_flight_is_outbound(core, ghost_id, flight),
            "recall_ghost_flight requires an Outbound flight building this ghost"
        );
        if let Some(world) = core.world_for_segment(ghost_id.originating_segment()) {
            let now = core.current_tick();
            // Read the material routing + the bill BEFORE the ghost row is
            // torn down below (the bill's home is the row).
            let lines = self.construction.flight_material_lines(world, flight);
            if let Some(energy) = self.construction.turn_around(world, flight, now) {
                self.release_construction_power(world, energy);
                // Flip the render entry to Returning at the symmetric
                // turn-around tick the SoA just stamped — before `remove_ghost`
                // below tears the ghost row down (the render entry outlives it).
                if let Some(new_return) = self.construction.flight_return_tick(world, flight) {
                    self.set_construction_flight_render_returning(world, flight, new_return);
                }
            }
            if !lines.is_empty() {
                // The D5 cancel sweep + binary aboard-gate, at the
                // replicated `CancelGhost` apply slot (identical pre-tick
                // position on every peer): sweep still-pending pickups +
                // release their reservations, or deposit the aboard kit
                // back keyed off the just-flipped return tick.
                let bill = self.ghost_materials(ghost_id);
                let return_tick = self
                    .construction
                    .flight_return_tick(world, flight)
                    .unwrap_or(now);
                if let Some(depot) = self.construction.world_depot(world) {
                    self.resolve_recalled_flight_materials(
                        core,
                        world,
                        bill.as_deref(),
                        &lines,
                        &depot,
                        now,
                        return_tick,
                    );
                } else {
                    debug_assert!(
                        false,
                        "recalled flight in world {world:?} with no depot — a depot \
                         teardown drops its flights"
                    );
                }
                self.construction.clear_flight_material_lines(world, flight);
            }
        }
        self.remove_ghost(core, ghost_id);
    }

    /// Applies one dispatched flight's **material side effects** at the
    /// shared post-wave position (the wave-position rule's
    /// material row): the server in its `post_core` dispatch-material step
    /// (`run_dispatch_material_effects`, private), every client mirror at
    /// its construction-event ingest (post-run) — so the core-state
    /// effects (`reserved_outgoing`, the hashed request-id counter, the
    /// pickup enqueues) land at the same wave-relative position on every
    /// peer and the boundary hash converges.
    ///
    /// Per bill line (the ghost spec's `materials`, replicated): allocate
    /// the line's correlation from the material segment's request-id
    /// counter (hashed state — both peers advance it here, after this
    /// tick's demand-gen), checked-`reserve_outgoing` the resolved demand
    /// slot, enqueue the pickup `PortWithdraw` keyed `dispatch_tick + 1`
    /// (the reservation is boundary-visible for exactly the one boundary
    /// between this step and the wave-head pickup), and stamp the
    /// flight row's [`MaterialLine`]s. Bill-less ghosts return
    /// `Ok(empty)` untouched (the P1a shape).
    ///
    /// `wire_correlations` is `None` on the server (allocate + stamp the
    /// values into the pending `GhostDispatched` broadcast) and
    /// `Some(event values)` on a mirror — the wire is authoritative and
    /// the identical local allocation is debug-asserted against it (the
    /// ghost free-list cross-check pattern; the local allocation itself
    /// is what keeps the hashed counter in lockstep).
    ///
    /// [`DispatchMaterialOutcome::Aborted`] ⇒ the dispatch **aborted in
    /// place**: a line's checked
    /// reserve failed (the wave between the decider's boundary read and
    /// this step drained the slot — the logistics belt-race posture) or
    /// the material link/resolution degraded inside the dispatch tick.
    /// Wire-event-free (every peer recomputes the identical failure from
    /// replicated state at this same position): partial reserves unwind,
    /// the flight turns around at `dispatch_tick` (elapsed 0 ⇒ it lands
    /// at the next both-peers advance), the server ledger releases, and
    /// the ghost falls back to `Intent` + the build queue. Nothing was
    /// enqueued ⇒ no bounce, no deposit-back.
    pub fn apply_dispatch_material_effects(
        &mut self,
        core: &Universe,
        world: WorldId,
        ghost_id: GhostId,
        flight: FlightId,
        dispatch_tick: Ticks,
        wire_correlations: Option<&[CoreCorrelationId]>,
    ) -> DispatchMaterialOutcome {
        let materials = self.ghost_materials(ghost_id).unwrap_or_default();
        if materials.is_empty() {
            debug_assert!(
                wire_correlations.is_none_or(<[CoreCorrelationId]>::is_empty),
                "bill-less dispatch carried wire correlations"
            );
            return DispatchMaterialOutcome::Applied(Vec::new());
        }
        let Some(depot) = self.construction.world_depot(world) else {
            debug_assert!(
                false,
                "dispatched flight's world {world:?} lost its depot mid-tick"
            );
            self.abort_dispatch_at_material_step(world, ghost_id, flight, dispatch_tick);
            return DispatchMaterialOutcome::Aborted;
        };
        // (1) Allocate the per-line correlations — BOTH peers advance the
        // hashed per-segment counter at this same post-wave position
        // (after this tick's demand-gen on every peer), so it stays in
        // lockstep. Allocated before the reserve attempt: an aborting
        // dispatch wastes its ids identically on every peer (monotonic,
        // never reused — the RequestId contract).
        let mseg = depot.material_station.segment;
        let mut correlations: Vec<CoreCorrelationId> = Vec::with_capacity(materials.len());
        {
            let Some(arc) = self.segment_spatial.get(&mseg) else {
                // `segment_spatial` reconciles lockstep with core's segment
                // set, and a bill-carrying dispatch passed the gate against
                // a live material segment this tick.
                debug_assert!(false, "material segment {mseg:?} has no spatial state");
                self.abort_dispatch_at_material_step(world, ghost_id, flight, dispatch_tick);
                return DispatchMaterialOutcome::Aborted;
            };
            let mut spatial = arc.lock().expect("spatial lock poisoned");
            for _ in 0..materials.len() {
                correlations.push(spatial.next_request_id());
            }
        }
        // (2) Reserve + enqueue under one material-segment lock.
        let pickup_tick = dispatch_tick.wrapping_add(1);
        let Some(lines) =
            reserve_and_enqueue_pickups(core, &depot, &materials, &correlations, pickup_tick)
        else {
            self.abort_dispatch_at_material_step(world, ghost_id, flight, dispatch_tick);
            return DispatchMaterialOutcome::Aborted;
        };
        // (3) Adopt the wire values (mirror) — authoritative per the
        // FlightInfo.request_id pattern; the local allocation above is the
        // lockstep counter advance and must match them exactly.
        if let Some(wire) = wire_correlations {
            debug_assert_eq!(
                correlations.as_slice(),
                wire,
                "mirror-allocated material correlations diverged from the wire — \
                 the hashed request-id counter desynced"
            );
            correlations = wire.to_vec();
        }
        // (4) Stamp the flight row (hashed; converges at this boundary on
        // every peer running this same step).
        let stamped = self
            .construction
            .set_flight_material_lines(world, flight, lines);
        debug_assert!(
            stamped,
            "dispatched flight row must be live at the material step"
        );
        DispatchMaterialOutcome::Applied(correlations)
    }

    /// Aborts a just-dispatched flight at the material step (see
    /// [`Self::apply_dispatch_material_effects`]'s `Err` contract): the
    /// flight turns around at `dispatch_tick` (the symmetric Option C
    /// flip with zero elapsed — it lands at the next both-peers advance),
    /// the server ledger releases the never-drained trip energy, and the
    /// ghost falls back to `Intent` + the build queue. Wire-event-free:
    /// every peer computes the identical abort from replicated state at
    /// the same post-wave position.
    fn abort_dispatch_at_material_step(
        &mut self,
        world: WorldId,
        ghost_id: GhostId,
        flight: FlightId,
        dispatch_tick: Ticks,
    ) {
        if let Some(energy) = self.construction.turn_around(world, flight, dispatch_tick) {
            self.release_construction_power(world, energy);
            // Mirror the flip into the render entry: `turn_around`
            // re-stamped the sim row's return to `dispatch_tick` (zero
            // elapsed), and without the same flip the entry would keep
            // rendering the full there-and-back until the margin sweep at
            // the ORIGINAL return. Same shape as the pickup-bounce
            // `DispatchAborted` flip; wire-event-free like the abort
            // itself (every peer runs this helper at the shared position).
            self.set_construction_flight_render_returning(world, flight, dispatch_tick);
        } else {
            debug_assert!(
                false,
                "material-step abort on a non-Outbound flight {flight:?}"
            );
        }
        let requeued = self
            .segment_spatial
            .get(&ghost_id.originating_segment())
            .map(|arc| {
                arc.lock()
                    .expect("spatial lock poisoned")
                    .ghosts_mut()
                    .set_state(ghost_id.sequence, GhostState::Intent)
            })
            .unwrap_or(false);
        if requeued {
            self.construction.enqueue_build(world, ghost_id);
            self.bump_ghost_render_generation(ghost_id.originating_segment());
        } else {
            debug_assert!(
                false,
                "material-step abort on a dead ghost row {ghost_id:?}"
            );
        }
    }

    /// The server's `post_core` **dispatch-material step** — the server
    /// half of the shared post-wave position (the client half is the
    /// construction-event ingest): applies the material side effects for
    /// THIS tick's dispatches and stamps the allocated correlations into
    /// the pending `GhostDispatched` events the bridge broadcasts.
    ///
    /// Position is load-bearing: after the logistics reacts (a
    /// same-bucket pickup enqueues after a redirect — every mirror
    /// replays that order via its pre-run drone ingest / post-run
    /// construction ingest split) and before the construction
    /// pickup-bounce react (same-bucket deposit-backs land after
    /// pickups, the client's `GhostDispatched`-then-`DispatchAborted`
    /// event order).
    fn run_dispatch_material_effects(&mut self, core: &Universe) {
        debug_assert!(!self.is_client_mirror, "server-only post_core step");
        for i in 0..self.last_construction_outputs.dispatches.len() {
            let (ghost_id, world, flight, dispatch_tick) =
                match &self.last_construction_outputs.dispatches[i] {
                    ConstructionEvent::GhostDispatched {
                        ghost_id,
                        world,
                        flight,
                        dispatch_tick,
                        ..
                    } => (*ghost_id, *world, *flight, *dispatch_tick),
                    _ => {
                        debug_assert!(false, "dispatches holds only GhostDispatched events");
                        continue;
                    }
                };
            if let DispatchMaterialOutcome::Applied(correlations) = self
                .apply_dispatch_material_effects(core, world, ghost_id, flight, dispatch_tick, None)
                && !correlations.is_empty()
                && let ConstructionEvent::GhostDispatched {
                    material_correlations,
                    ..
                } = &mut self.last_construction_outputs.dispatches[i]
            {
                *material_correlations = correlations;
            }
            // On Aborted the event keeps its empty correlations: the abort
            // was computed from replicated state, and every mirror's ingest
            // recomputes the identical abort from the same inputs.
        }
    }

    /// Server-authoritative reaction to this tick's **construction pickup
    /// bounces** (the construction-routed partition of the wave-head
    /// withdraw-bounce log): a bounced pickup means the resolved depot
    /// slot was re-typed inside the one-tick reserve→pickup window — core
    /// released the line's reservation and debited nothing. The dispatch
    /// **aborts**: compose a self-contained
    /// [`ConstructionEvent::DispatchAborted`] (flip `Returning` at the
    /// symmetric return, ghost falls back to `Intent`, deposit-backs for
    /// exactly the **debited** lines keyed
    /// `tick_later(return, now + 1)`), apply it locally through the SAME
    /// path every mirror's ingest uses ([`Self::apply_dispatch_aborted`]),
    /// and stage it for the bridge broadcast.
    ///
    /// Bounces arrive in worker-grab order — sorted by correlation before
    /// any hashed-state touch (the standing determinism rule); a
    /// multi-line kit bouncing several lines in one drain aborts once
    /// (lines grouped per flight). Deposit-backs are gated on the owner
    /// identity (the aboard-gate): material station alive per the
    /// depot's place-time claim → recover; gone/reused → the
    /// observational `CargoDropped` (merged + re-sorted into this tick's
    /// wire vector; the logistics react already assigned it).
    fn react_to_construction_pickup_bounces(
        &mut self,
        core: &Universe,
        current_tick: Ticks,
        bounces: Vec<CoreCorrelationId>,
    ) {
        if bounces.is_empty() {
            return;
        }
        let mut sorted = bounces;
        sorted.sort_unstable();
        // Group by owning flight, preserving first-bounced-correlation
        // order (deterministic — the vec was just sorted).
        let mut per_flight: Vec<((WorldId, FlightId), Vec<CoreCorrelationId>)> = Vec::new();
        for correlation in sorted {
            let Some(key) = self.construction.find_material_flight(correlation) else {
                debug_assert!(
                    false,
                    "construction-routed pickup bounce {correlation:?} lost its flight — \
                     the partition matched it this same pass"
                );
                continue;
            };
            match per_flight.iter_mut().find(|(k, _)| *k == key) {
                Some((_, v)) => v.push(correlation),
                None => per_flight.push((key, vec![correlation])),
            }
        }
        let mut drops: Vec<CargoDropped> = Vec::new();
        for ((world, flight), bounced) in per_flight {
            let (Some(ghost_id), Some(dispatch_tick)) = (
                self.construction.flight_ghost(world, flight),
                self.construction.flight_dispatch_tick(world, flight),
            ) else {
                debug_assert!(false, "bounced pickup's flight {flight:?} has no live row");
                continue;
            };
            let lines = self.construction.flight_material_lines(world, flight);
            let materials = self.ghost_materials(ghost_id).unwrap_or_default();
            debug_assert_eq!(
                lines.len(),
                materials.len(),
                "flight lines out of step with the ghost bill — the D6 gate pins them"
            );
            let Some(depot) = self.construction.world_depot(world) else {
                debug_assert!(false, "bounced pickup in world {world:?} with no depot");
                continue;
            };
            // The abort's turn-around timing (absolute on the wire so the
            // apply is clock-free on every peer): at the pickup tick,
            // elapsed == 1 ⇒ return == now + 1 — and the min-2 travel leg
            // guarantees the flight is still Outbound here (arrival is
            // strictly after the pickup).
            let elapsed = current_tick.wrapping_sub(dispatch_tick);
            let return_tick = current_tick.wrapping_add(elapsed);
            let deposit_at_tick = tick_later(return_tick, current_tick.wrapping_add(1));
            let mseg = depot.material_station.segment;
            let mstation = depot.material_station.local;
            // Owner-identity gate for the debited lines (the
            // aboard-gate discipline).
            let live_generation = core
                .segment_arc(mseg)
                .and_then(|arc| {
                    let seg = arc.lock().expect("segment lock poisoned");
                    let arrays = seg.port_state().slot_banks();
                    if arrays.is_valid(mstation) {
                        arrays.generation(mstation.idx())
                    } else {
                        None
                    }
                })
                .filter(|g| u16::from(*g) == depot.material_station_generation);
            let mut deposit_backs: Vec<MaterialDepositBack> = Vec::new();
            for (line, &(item, qty)) in lines.iter().zip(&materials) {
                if bounced.contains(&line.correlation) {
                    continue; // bounced ⇒ consumed nothing to give back
                }
                match live_generation {
                    Some(_) => deposit_backs.push(MaterialDepositBack {
                        correlation: line.correlation,
                        slot: line.slot,
                        item,
                        qty,
                    }),
                    None => drops.push(CargoDropped {
                        correlation: line.correlation,
                        world,
                        station: depot.material_station,
                        item,
                        qty,
                    }),
                }
            }
            let event = ConstructionEvent::DispatchAborted {
                ghost_id,
                world,
                flight,
                return_tick,
                material_segment: mseg,
                material_station: mstation,
                // Unread at apply when `deposit_backs` is empty (the
                // owner-gone arm) — carry the zero stamp then.
                material_station_generation: live_generation.unwrap_or_default(),
                deposit_at_tick,
                deposit_backs,
            };
            // Apply locally through the SAME path every mirror's ingest
            // uses, then stage for the bridge broadcast (the
            // sweep-locally-then-broadcast pattern).
            self.apply_dispatch_aborted(core, &event);
            self.last_construction_outputs.aborts.push(event);
        }
        if !drops.is_empty() {
            // The logistics deposit-bounce react already assigned this
            // tick's sorted `last_cargo_dropped` — merge and re-sort
            // (observational; determinism only needs a reproducible order).
            self.last_cargo_dropped.append(&mut drops);
            self.last_cargo_dropped.sort_by_key(|d| d.correlation);
        }
    }

    /// Applies a replicated [`ConstructionEvent::DispatchAborted`] — the
    /// single apply path shared by the server's pickup-bounce react (its
    /// local apply at compose) and every client mirror's construction
    /// ingest, so the hashed effects land identically on all peers:
    /// flight → `Returning` at the absolute wire `return_tick` (pool
    /// frees at landing), ledger release (mirror no-op), routing lines
    /// cleared, ghost → `Intent` + build queue, and the debited lines'
    /// deposit-back `PortDeposit`s enqueued at the wire
    /// `deposit_at_tick`. Clock-free: every tick field is carried.
    pub fn apply_dispatch_aborted(&mut self, core: &Universe, event: &ConstructionEvent) {
        let ConstructionEvent::DispatchAborted {
            ghost_id,
            world,
            flight,
            return_tick,
            material_segment,
            material_station,
            material_station_generation,
            deposit_at_tick,
            deposit_backs,
        } = event
        else {
            debug_assert!(
                false,
                "apply_dispatch_aborted requires a DispatchAborted event"
            );
            return;
        };
        let flipped = self
            .construction
            .set_flight_returning(*world, *flight, *return_tick);
        debug_assert!(
            flipped,
            "DispatchAborted on a non-Outbound flight {flight:?}"
        );
        // Mirror the flip into the render entry: early turn-around at
        // the absolute wire `return_tick`. Both peers apply this event, so
        // both entries flip identically.
        if flipped {
            self.set_construction_flight_render_returning(*world, *flight, *return_tick);
        }
        // The trip's stamped energy was reserved but never drained (the
        // drain fires only at a true arrival) — release the server ledger
        // (a mirror's ledger is empty; uniform no-op).
        if let Some(energy) = self.construction.flight_reserved_energy(*world, *flight) {
            self.release_construction_power(*world, energy);
        }
        self.construction
            .clear_flight_material_lines(*world, *flight);
        // Ghost falls back to Intent + the queue (ascending order via the
        // binary-search insert). The row is live: an abort fires at the
        // pickup tick, strictly before arrival (min-2 leg), and a same-tick
        // ghost teardown (cancel / segment death, both pre-wave) would have
        // swept the pickups before they could bounce.
        let requeued = self
            .segment_spatial
            .get(&ghost_id.originating_segment())
            .map(|arc| {
                arc.lock()
                    .expect("spatial lock poisoned")
                    .ghosts_mut()
                    .set_state(ghost_id.sequence, GhostState::Intent)
            })
            .unwrap_or(false);
        if requeued {
            self.construction.enqueue_build(*world, *ghost_id);
            self.bump_ghost_render_generation(ghost_id.originating_segment());
        } else {
            debug_assert!(false, "DispatchAborted ghost {ghost_id:?} has no live row");
        }
        if !deposit_backs.is_empty()
            && let Some(seg_arc) = core.segment_arc(*material_segment)
        {
            let mut seg = seg_arc.lock().expect("segment lock poisoned");
            let port = seg.port_state_mut();
            for db in deposit_backs {
                port.enqueue_effect(
                    *deposit_at_tick,
                    EnqueuedEffect {
                        correlation: db.correlation,
                        effect: CoreEffect::PortDeposit {
                            port: CorePort {
                                segment: *material_segment,
                                port: PortId {
                                    bank: *material_station,
                                    slot: db.slot,
                                },
                            },
                            bank_generation: *material_station_generation,
                            item: db.item,
                            qty: db.qty,
                        },
                    },
                );
            }
        }
    }

    /// Resolves a recalled `Outbound` flight's material state — the D5
    /// **cancel sweep + binary aboard-gate**, shared by all three
    /// recall-shaped positions (each a replicated, identical-on-every-peer
    /// slot): the `CancelGhost` apply ([`Self::recall_ghost_flight`]), the
    /// dead-ghost orphan turn-around
    /// ([`Self::reconcile_construction_orphans`]), and the depot teardown
    /// ([`Self::teardown_depot`]).
    ///
    /// The gate is **binary** because all of a flight's pickups share the
    /// single tick `dispatch + 1` and any pickup bounce flipped the
    /// flight `Returning` at that tick's `post_core` (this path only runs
    /// for a still-`Outbound` recall): the pickups are **all-pending XOR
    /// all-debited**, decided by one `has_pending_effect` peek over
    /// replicated state.
    ///
    /// * **All-pending** (the recall beat the pickup — including the
    ///   cancel-at-pickup-tick race, where the pre-wave apply slot beats
    ///   the wave-head drain): sweep every line's queued `PortWithdraw`
    ///   and release its reservation **from the swept entry itself**
    ///   (`(slot, qty)` ride the effect — the cancel-lane
    ///   release-from-swept discipline; no bill read). No deposit-back.
    /// * **All-debited** (the kit is aboard): enqueue the full bill back
    ///   at the exact slots the pickup debited, keyed
    ///   `tick_later(return_tick, now + 1)`, gated on the owner identity
    ///   (the aboard-gate): material station alive per the depot's
    ///   place-time claim → deposit-backs (a since-retyped slot
    ///   re-bounces them into the one-hop observational drop); gone /
    ///   reused → the server stages per-line `CargoDropped` instead
    ///   (never donate the kit to an unrelated occupant). Reading the
    ///   bill requires the ghost's spec: `bill: None` (the ghost row died
    ///   with its segment while the kit is aboard) is ruled out by the
    ///   segment-lifecycle contract (GH #204) — loud in debug, a
    ///   deterministic skip in release (conservation holds; the debited
    ///   items have no readable identity to deposit or report).
    // The args mirror the recall context one-for-one (world / bill /
    // routing lines / depot link / the two recall ticks); grouping them
    // into an ad-hoc struct would obscure the three call sites without
    // aiding any of them.
    #[allow(clippy::too_many_arguments)]
    fn resolve_recalled_flight_materials(
        &mut self,
        core: &Universe,
        world: WorldId,
        bill: Option<&[(ItemType, u16)]>,
        lines: &[MaterialLine],
        depot: &ConstructionDepot,
        now: Ticks,
        return_tick: Ticks,
    ) {
        if lines.is_empty() {
            return;
        }
        let mseg = depot.material_station.segment;
        let mstation = depot.material_station.local;
        let Some(seg_arc) = core.segment_arc(mseg) else {
            // The material segment itself is gone (removed with its world)
            // — every queued effect died with it; nothing to sweep or
            // deposit.
            return;
        };
        let mut seg = seg_arc.lock().expect("segment lock poisoned");
        let port = seg.port_state_mut();
        let pending = port.has_pending_effect(lines[0].correlation, &[EffectKind::Withdraw]);
        debug_assert!(
            lines.iter().all(
                |l| port.has_pending_effect(l.correlation, &[EffectKind::Withdraw]) == pending
            ),
            "pickup pendings torn across one flight's lines — the single-pickup-tick \
             invariant broke"
        );
        if pending {
            let mut swept_reservations: Vec<(SlotId, u16)> = Vec::new();
            for line in lines {
                for ee in port.sweep_effects(line.correlation, &[EffectKind::Withdraw]) {
                    if let CoreEffect::PortWithdraw { port: p, qty, .. } = ee.effect {
                        swept_reservations.push((p.port.slot, qty));
                    }
                }
            }
            let arrays = port.slot_banks_mut();
            for &(slot, qty) in &swept_reservations {
                arrays.release_outgoing_reservation(mstation, slot, qty);
            }
            if !swept_reservations.is_empty() {
                seg.mark_slot_banks_dirty_batch(&[mstation]);
            }
            return;
        }
        // Kit aboard — all lines debited.
        let Some(bill) = bill.filter(|b| b.len() == lines.len()) else {
            debug_assert!(
                false,
                "recalled construction kit aboard with an unreadable bill (the ghost row \
                 died with its segment) — the segment-lifecycle contract (GH #204) rules \
                 this out; skipping deterministically"
            );
            return;
        };
        let live_generation = {
            let arrays = port.slot_banks();
            if arrays.is_valid(mstation) {
                arrays.generation(mstation.idx())
            } else {
                None
            }
        }
        .filter(|g| u16::from(*g) == depot.material_station_generation);
        match live_generation {
            Some(generation) => {
                let at_tick = tick_later(return_tick, now.wrapping_add(1));
                for (line, &(item, qty)) in lines.iter().zip(bill) {
                    port.enqueue_effect(
                        at_tick,
                        EnqueuedEffect {
                            correlation: line.correlation,
                            effect: CoreEffect::PortDeposit {
                                port: CorePort {
                                    segment: mseg,
                                    port: PortId {
                                        bank: mstation,
                                        slot: line.slot,
                                    },
                                },
                                bank_generation: generation,
                                item,
                                qty,
                            },
                        },
                    );
                }
            }
            None => {
                // Owner gone/reused while the kit is aboard — notify,
                // never donate. Server-only observational staging;
                // the react drains + sorts it into this tick's
                // `cargo_dropped` wire vector (the pre-tick cancel apply
                // and the pre_core reconcile both precede this tick's
                // react).
                if !self.is_client_mirror {
                    for (line, &(item, qty)) in lines.iter().zip(bill) {
                        self.pending_cargo_dropped.push(CargoDropped {
                            correlation: line.correlation,
                            world,
                            station: depot.material_station,
                            item,
                            qty,
                        });
                    }
                }
            }
        }
    }

    /// Reads a placed ghost's `(slot generation, lifecycle state)` for apply-
    /// time ref validation + the config-/cancel-lockout. Returns
    /// `None` if the originating segment is absent or the slot is
    /// out-of-range / tombstoned. The caller (`apply_wire_ghost_batch`)
    /// compares the generation against the `GhostIdRef::External` ABA claim and
    /// checks `state == Intent` for the lockout. Both columns are replicated +
    /// hashed, so the read is identical on every peer (lockstep).
    pub fn ghost_row_status(&self, ghost_id: GhostId) -> Option<(u16, GhostState)> {
        let arc = self.segment_spatial.get(&ghost_id.originating_segment())?;
        let guard = arc.lock().expect("spatial lock poisoned");
        let ghosts = guard.ghosts();
        // Explicit liveness gate. The apply-time ABA check is `is_active &&
        // generation == stamp`; `state()` already returns `None` for a
        // tombstoned slot (so the `?` below short-circuits), but `generation()`
        // returns for a tombstoned-but-in-range slot — gate `is_active`
        // explicitly so the live-half of the ABA check can't silently vanish if
        // those accessors ever change.
        if !ghosts.is_active_slot(ghost_id.sequence) {
            return None;
        }
        Some((
            ghosts.generation(ghost_id.sequence)?,
            ghosts.state(ghost_id.sequence)?,
        ))
    }

    /// A placed ghost's material bill (cloned from the replicated spec),
    /// or `None` if the originating segment is absent or the slot is
    /// dead. Read by the D6 bill-equality configure gate
    /// ([`apply_wire_ghost_batch`](crate::mutation::apply_wire_ghost_batch))
    /// and the recall-shaped material resolution (deposit-back
    /// composition) — replicated + hashed, so identical on every peer.
    pub fn ghost_materials(&self, ghost_id: GhostId) -> Option<Vec<(ItemType, u16)>> {
        let arc = self.segment_spatial.get(&ghost_id.originating_segment())?;
        let guard = arc.lock().expect("spatial lock poisoned");
        guard
            .ghosts()
            .spec(ghost_id.sequence)
            .map(|spec| spec.materials.clone())
    }

    /// True iff `ghost_id` is a `Construction { flight }` ghost whose flight is
    /// still `Outbound` and builds exactly this ghost (the `ghost_ids` ABA
    /// back-ref) — the relaxed config-/cancel-lockout predicate, read
    /// at the apply seam
    /// ([`apply_wire_ghost_batch`](crate::mutation::apply_wire_ghost_batch)).
    /// While `Outbound`, a configure rewrites the spec the arrival commit reads
    /// (the spec lives on the `GhostArrays` column, not captured into the flight)
    /// and a cancel recalls the drone; once the flight flips `Returning` (the
    /// born-config `Add` is committed) this returns `false` and the op locks out.
    /// Reads only replicated, hashed flight state ⇒ identical verdict on every
    /// peer (lockstep). `false` if the originating segment's world is gone or the
    /// flight slot was reused (the back-ref fails — the correct lockout).
    pub fn ghost_flight_is_outbound(
        &self,
        core: &Universe,
        ghost_id: GhostId,
        flight: FlightId,
    ) -> bool {
        core.world_for_segment(ghost_id.originating_segment())
            .is_some_and(|world| {
                self.construction
                    .flight_is_outbound(world, ghost_id, flight)
            })
    }

    /// Whole-spec replace of a placed ghost's born-config payload
    /// (`ConfigureGhost`) — target + material bill atomically: replaces the
    /// `GhostArrays` `specs` column for
    /// `ghost_id`. Called by the shared
    /// [`apply_wire_ghost_batch`](crate::mutation::apply_wire_ghost_batch) on
    /// **both** server and client at a configure's `apply_at_tick` — the same
    /// op on both sides at the same tick, so the row stays lockstep. The
    /// caller has already validated the ref (live slot + ABA generation +
    /// segment-in-world), the relaxed config-lockout, and the D6
    /// bill-equality gate for a dispatched ghost. Returns `true` if a
    /// live row was reconfigured. No-op if the originating segment is absent.
    pub fn reconfigure_ghost(&mut self, ghost_id: GhostId, spec: GhostSpec) -> bool {
        let reconfigured = self
            .segment_spatial
            .get(&ghost_id.originating_segment())
            .map(|arc| {
                arc.lock()
                    .expect("spatial lock poisoned")
                    .ghosts_mut()
                    .reconfigure(ghost_id.sequence, spec)
            })
            .unwrap_or(false);
        if reconfigured {
            // The spec (a rendered field) changed.
            self.bump_ghost_render_generation(ghost_id.originating_segment());
        }
        reconfigured
    }

    /// Transitions a ghost `Construction → Building { add_apply_tick, add_handle }`:
    /// the drone arrived and the born-config `Add` was scheduled at
    /// `add_apply_tick` under `add_handle`. Called on the **server** in the
    /// construction bridge (after `CompositionDriver::run`, before the world
    /// checksum) and on the **client** in the `GhostCommitting` ingest (post-run,
    /// before the checksum) — the same replicated-transition slot as
    /// `GhostDispatched`, so the hashed row converges every tick. `add_handle` is
    /// carried on the hashed row so a resyncing/late-joining client rebuilds its
    /// `ghost_add_handles` index from the installed `Building` rows. Returns
    /// `true` if a live row was transitioned; no-op if the segment is absent.
    pub fn mark_ghost_building(
        &mut self,
        ghost_id: GhostId,
        add_apply_tick: Ticks,
        add_handle: ScheduledMutationHandle,
    ) -> bool {
        let transitioned = self
            .segment_spatial
            .get(&ghost_id.originating_segment())
            .map(|arc| {
                arc.lock()
                    .expect("spatial lock poisoned")
                    .ghosts_mut()
                    .set_state(
                        ghost_id.sequence,
                        GhostState::Building {
                            add_apply_tick,
                            add_handle,
                        },
                    )
            })
            .unwrap_or(false);
        if transitioned {
            // Ghost state Construction → Building changed a rendered field.
            self.bump_ghost_render_generation(ghost_id.originating_segment());
        }
        transitioned
    }

    /// Collects the `(add_handle → ghost_id)` linkage of every live `Building`
    /// ghost across all segments. A resyncing/late-joining client
    /// calls this after installing the resync rows (and after any
    /// `ghost_add_handles.clear()`) to rebuild its handle-match teardown index
    /// from the canonical `Building` rows — the side map is learned only from
    /// live `GhostCommitting` and is cleared on resync, so the rows are the
    /// source of truth.
    pub fn collect_building_ghost_links(&self) -> Vec<(ScheduledMutationHandle, GhostId)> {
        let mut links = Vec::new();
        for (&seg_id, arc) in &self.segment_spatial {
            let guard = arc.lock().expect("spatial lock poisoned");
            let ghosts = guard.ghosts();
            for seq in ghosts.active_sequences() {
                if let Some(GhostState::Building { add_handle, .. }) = ghosts.state(seq) {
                    links.push((add_handle, GhostId::from_segment(seg_id, seq)));
                }
            }
        }
        links
    }

    /// Looks up a single flight by its [`CoreCorrelationId`]
    /// (`== FlightInfo.request_id`). Returns `None` when the flight has been
    /// auto-cleaned (past `return_tick + small_margin`) or never existed in this
    /// mirror's view.
    pub fn flight(&self, correlation: CoreCorrelationId) -> Option<&ActiveFlight> {
        self.active_flights.get(&correlation)
    }

    /// Inserts (or replaces) an [`ActiveFlight`] entry.
    /// Ingest paths call this on `FlightInfo` receipt; tests may
    /// also use it directly. Returns the previous entry, if any —
    /// duplicate inserts are a server bug, but we leave detection to
    /// the caller (this method is content-addressable, idempotent
    /// for the same `FlightInfo`).
    pub fn upsert_active_flight(&mut self, flight: FlightInfo) -> Option<ActiveFlight> {
        let prev = self.active_flights.insert(
            flight.request_id,
            ActiveFlight {
                flight,
                status: FlightStatus::Active,
            },
        );
        self.bump_flights_render_generation();
        prev
    }

    /// Bumps [`Self::flights_render_generation`]. Called at every
    /// `active_flights` registry-mutation site so a client's Phase-2 render
    /// publish (generation-gated) rebuilds the flight projection exactly
    /// when the registry changed. A missed bump = a silently stale
    /// projection (the render analog of a missed wake); over-bumping only
    /// costs a redundant wholesale copy. Never touches the determinism
    /// oracle.
    #[inline]
    fn bump_flights_render_generation(&mut self) {
        self.flights_render_generation = self.flights_render_generation.wrapping_add(1);
    }

    /// Wholesale-REPLACE the in-flight registry from a save/resync projection:
    /// clear, re-key each entry by its flight's `CoreCorrelationId`
    /// (`== FlightInfo.request_id`), and bump the render generation so a
    /// client's Phase-2 projection rebuilds. The shared install seam for BOTH
    /// [`Self::apply_spatial_snapshot`] (SAVE) and
    /// [`Self::apply_spatial_universe_context`] (resync) — a single loop so the
    /// two restore paths cannot drift (the drift that opened). Never
    /// reads any `DroneNetwork`, so a flight whose owning network was removed
    /// pre-save installs fine.
    fn install_active_flights(&mut self, flights: Vec<ActiveFlight>) {
        self.active_flights.clear();
        for entry in flights {
            self.active_flights.insert(entry.flight.request_id, entry);
        }
        // Wholesale REPLACE — the client's render projection must rebuild.
        self.bump_flights_render_generation();
    }

    /// Updates the lifecycle status of an existing entry. No-op (and
    /// returns `false`) when the entry has already been cleaned up;
    /// the cancellation apply path is idempotent so this is fine.
    pub fn update_flight_status(
        &mut self,
        correlation: CoreCorrelationId,
        status: FlightStatus,
    ) -> bool {
        let found = if let Some(entry) = self.active_flights.get_mut(&correlation) {
            entry.status = status;
            true
        } else {
            false
        };
        if found {
            self.bump_flights_render_generation();
        }
        found
    }

    /// Removes the named flight from the registry. Used by the
    /// auto-cleanup pass after `return_tick` and by the explicit
    /// remove path in cancellation flows that no longer need to be
    /// drawn.
    pub fn remove_active_flight(&mut self, correlation: CoreCorrelationId) -> Option<ActiveFlight> {
        let removed = self.active_flights.remove(&correlation);
        if removed.is_some() {
            self.bump_flights_render_generation();
        }
        removed
    }

    /// Drops every flight whose effective end-tick is at or before
    /// `current_tick - margin`. Effective end is `return_tick` for
    /// every status except [`FlightStatus::ConvertedReturning`],
    /// which substitutes `new_return_tick`. Margin gives the
    /// renderer a few ticks of grace for the trail to fade.
    pub fn cleanup_completed_flights(&mut self, current_tick: Ticks, margin: Ticks) {
        let cutoff = current_tick.saturating_sub(margin);
        let before = self.active_flights.len();
        self.active_flights.retain(|_, entry| {
            let end_tick = match entry.status {
                FlightStatus::ConvertedReturning { new_return_tick } => new_return_tick,
                _ => entry.flight.return_tick,
            };
            end_tick > cutoff
        });
        if self.active_flights.len() != before {
            self.bump_flights_render_generation();
        }
    }

    // =========================================================================
    // construction-flight render registry + ghost render generations
    // =========================================================================

    /// Trail-fade grace: a completed flight's render entry survives this many
    /// ticks past its effective end-tick before the `pre_core` sweep drops it.
    /// Shared by the logistics [`Self::cleanup_completed_flights`] and the
    /// construction [`Self::cleanup_construction_flight_render`] sweeps.
    const ACTIVE_FLIGHT_RENDER_MARGIN: Ticks = 4;

    /// Iterates every projected in-motion construction flight, in the
    /// registry's deterministic `(WorldId, FlightId)` order. Read by a
    /// client's Phase-2 render publish (never hashed / saved / wired).
    pub fn active_construction_flights(
        &self,
    ) -> impl Iterator<Item = &ConstructionFlightRenderEntry> + '_ {
        self.active_construction_flights.values()
    }

    /// The current render-only publish cursor for
    /// [`Self::active_construction_flights`]. See
    /// [`Self::flights_render_generation`] for the event-paced-publish
    /// contract.
    pub fn construction_render_generation(&self) -> u64 {
        self.construction_render_generation
    }

    /// The render-only publish cursor for `segment`'s ghost SoA (absent ≡
    /// `0`, i.e. no ghost activity yet). A client's Phase-2 render publish
    /// rebuilds that segment's ghost projection bucket only when this moves.
    /// Monotonic (wrapping) — compare for inequality, never ordering.
    pub fn ghost_render_generation(&self, segment: SegmentId) -> u64 {
        self.ghost_render_generations
            .get(&segment)
            .copied()
            .unwrap_or(0)
    }

    #[inline]
    fn bump_construction_render_generation(&mut self) {
        self.construction_render_generation = self.construction_render_generation.wrapping_add(1);
    }

    /// Bumps `segment`'s ghost render cursor (allocating the entry at `1` on
    /// first ghost activity). Called at every `GhostArrays` mutation site +
    /// the resync installs. A missed bump = a silently stale ghost
    /// projection (the render analog of a missed wake); over-bumping only
    /// costs a redundant per-segment wholesale copy.
    #[inline]
    fn bump_ghost_render_generation(&mut self, segment: SegmentId) {
        Self::bump_ghost_render_generation_in(&mut self.ghost_render_generations, segment);
    }

    /// Disjoint-field form of [`Self::bump_ghost_render_generation`] — takes
    /// the map directly so it can bump at a mutation site where a
    /// `self.construction` (`depot`) borrow is live across the scan (the
    /// dispatch decider), where the `&mut self` method would not borrow-check.
    #[inline]
    fn bump_ghost_render_generation_in(
        generations: &mut BTreeMap<SegmentId, u64>,
        segment: SegmentId,
    ) {
        let cursor = generations.entry(segment).or_insert(0);
        *cursor = cursor.wrapping_add(1);
    }

    /// Opens an `Outbound` render entry for a freshly-dispatched
    /// construction flight (the `&mut self` path — the client mirror apply).
    /// The server decider inlines the equivalent disjoint-field writes
    /// because its `depot` binding borrows `self.construction` across the
    /// dispatch scan; both build the identical [`ConstructionFlightRenderEntry`]
    /// via [`ConstructionFlightRenderEntry::outbound`], so every peer
    /// populates the registry identically.
    fn open_construction_flight_render(
        &mut self,
        world: WorldId,
        flight: FlightId,
        entry: ConstructionFlightRenderEntry,
    ) {
        self.active_construction_flights
            .insert((world, flight), entry);
        self.bump_construction_render_generation();
    }

    /// Flips a live render entry to `Returning` with an early turn-around
    /// `return_tick` (pickup-bounce abort / cancel recall). Best-effort: a
    /// no-op if the entry is absent (a peer that never opened it — e.g. a
    /// late-joiner whose bundle rebuild skipped the torn-down ghost).
    fn set_construction_flight_render_returning(
        &mut self,
        world: WorldId,
        flight: FlightId,
        return_tick: Ticks,
    ) {
        if let Some(entry) = self.active_construction_flights.get_mut(&(world, flight)) {
            entry.return_tick = return_tick;
            entry.status = ConstructionFlightRenderStatus::Returning;
            self.bump_construction_render_generation();
        }
    }

    /// Marks every render entry of `world` `Terminated` (depot teardown —
    /// the "vanish"). The entries then ride the normal margin sweep;
    /// `factory_client::construction_flight_position_at` returns `None` for a
    /// `Terminated` entry so the embedder collapses the trail.
    fn terminate_construction_flight_render(&mut self, world: WorldId) {
        let mut changed = false;
        for ((w, _), entry) in self.active_construction_flights.iter_mut() {
            if *w == world && entry.status != ConstructionFlightRenderStatus::Terminated {
                entry.status = ConstructionFlightRenderStatus::Terminated;
                changed = true;
            }
        }
        if changed {
            self.bump_construction_render_generation();
        }
    }

    /// Drops every render entry of `world` (world removal / unsubscribe) —
    /// unlike logistics flights there is no per-flight cancel wire to
    /// converge through, so the scrub-site drop is the primary path (the
    /// margin sweep is the backstop).
    fn drop_construction_flight_render_for_world(&mut self, world: WorldId) {
        let before = self.active_construction_flights.len();
        self.active_construction_flights
            .retain(|(w, _), _| *w != world);
        if self.active_construction_flights.len() != before {
            self.bump_construction_render_generation();
        }
    }

    /// Auto-cleans render entries whose effective end-tick (`return_tick`,
    /// re-stamped on a turn-around) is at or before `current_tick - margin`
    /// — the construction analog of [`Self::cleanup_completed_flights`],
    /// giving renderers a few ticks of grace for the trail to fade.
    fn cleanup_construction_flight_render(&mut self, current_tick: Ticks, margin: Ticks) {
        let cutoff = current_tick.saturating_sub(margin);
        let before = self.active_construction_flights.len();
        self.active_construction_flights
            .retain(|_, entry| entry.return_tick > cutoff);
        if self.active_construction_flights.len() != before {
            self.bump_construction_render_generation();
        }
    }

    /// Rebuilds `world`'s construction-flight render entries from the
    /// installed sim-half rows (the per-world resync REPLACE). Best-effort
    /// (the degrade): a flight whose ghost row is already torn down has
    /// no `dest` and is **skipped** — never fabricate coordinates. Always
    /// bumps the cursor (a wholesale REPLACE the client must re-publish
    /// from). `origin` = the depot coords; `dest` = the ghost row coords;
    /// `status` mirrors the sim-half [`ConstructionFlightState`]
    /// (`Returning`'s symmetric interpolation is position-correct for a
    /// normally-arrived flight too, since its unchanged `return_tick` makes
    /// the turn point fall exactly at `arrival_tick`).
    fn rebuild_construction_flight_render_for_world(&mut self, world: WorldId) {
        self.active_construction_flights
            .retain(|(w, _), _| *w != world);
        let Some(depot_coords) = self.construction.world_depot(world).map(|d| d.coords) else {
            self.bump_construction_render_generation();
            return;
        };
        let flights = self.construction.world_construction_flights(world);
        let mut rebuilt: Vec<((WorldId, FlightId), ConstructionFlightRenderEntry)> = Vec::new();
        for flight in flights.active_flight_ids() {
            let (
                Some(ghost_id),
                Some(dispatch_tick),
                Some(arrival_tick),
                Some(return_tick),
                Some(state),
            ) = (
                flights.ghost_id(flight),
                flights.dispatch_tick(flight),
                flights.arrival_tick(flight),
                flights.return_tick(flight),
                flights.state(flight),
            )
            else {
                continue;
            };
            let Some(dest) = self
                .segment_spatial
                .get(&ghost_id.originating_segment())
                .and_then(|arc| {
                    arc.lock()
                        .ok()
                        .and_then(|g| g.ghosts().coords(ghost_id.sequence))
                })
            else {
                // Return-leg flight whose ghost row is already torn down —
                // no dest, skip (never invent coordinates).
                continue;
            };
            let status = match state {
                ConstructionFlightState::Outbound => ConstructionFlightRenderStatus::Outbound,
                ConstructionFlightState::Returning => ConstructionFlightRenderStatus::Returning,
            };
            rebuilt.push((
                (world, flight),
                ConstructionFlightRenderEntry {
                    ghost_id,
                    origin: depot_coords,
                    dest,
                    dispatch_tick,
                    arrival_tick,
                    return_tick,
                    status,
                },
            ));
        }
        for (key, entry) in rebuilt {
            self.active_construction_flights.insert(key, entry);
        }
        self.bump_construction_render_generation();
    }
}

// =============================================================================
// enqueue_flight_events / touching-world helpers / cancel-lane
// =============================================================================

impl SpatialSim {
    // There is no `reserve_flight_energy` / `release_flight_energy`
    // pair anymore: core holds no energy reservation state.
    // The server's flight commit gates `charge − ledger ≥ cost` against
    // the live `PowerBufferArrays` charge + the server-only
    // `power_drain_ledger` (`enqueue_outputs` Pass 1), and the only
    // lockstep artifact is the queued `PowerBufferDrain` effect — the
    // per-flight ingress (`enqueue_flight_events`) reserves nothing.

    /// Attempts the outgoing-cargo reservation for `flight` on the
    /// supplier slot, inside `seg` (which MUST be the supplier segment —
    /// `target_station_for(Withdraw, flight).0`): a stale
    /// supplier cache can commit a flight against availability a belt has
    /// since drained, so the live `available_to_supply` is re-checked here.
    /// On success the supplier station is marked dirty (`reserved_outgoing`
    /// is client-visible via `SlotInfo`).
    ///
    /// Returns an [`OutgoingReserveOutcome`] so callers can keep the right
    /// posture: `Insufficient` (live `< quantity`) is the EXPECTED belt-race
    /// drop; `InvalidSlot` (`slot_available_to_supply == None` — a dead/OOB
    /// slot on a held segment, which the `reject_invalid_flight_targets`
    /// pre-pass does not catch at the
    /// slot level) is a malformed-flight tripwire the caller `debug_assert!`s
    /// **after releasing the segment lock** (no-poison). Callers handle the
    /// supplier-segment-ABSENT case separately (do NOT call this — leave the
    /// pre-existing partial-apply behavior; see
    /// `reject_invalid_flight_targets`'s scope note).
    #[must_use = "a failed outgoing reserve must abort the flight commit and roll back energy"]
    fn reserve_flight_outgoing(seg: &mut Segment, flight: &FlightInfo) -> OutgoingReserveOutcome {
        let (_supplier_seg, supplier_station, supplier_slot) = flight_supplier(flight);
        let available = seg
            .port_state()
            .slot_banks()
            .slot_available_to_supply(supplier_station, supplier_slot);
        match available {
            None => OutgoingReserveOutcome::InvalidSlot,
            Some(avail) if avail < flight.quantity => OutgoingReserveOutcome::Insufficient,
            // Cross-item-withdrawal guard (enqueue half): if the supply
            // slot was re-typed since the scheduler decided this flight,
            // the type-blind `PortWithdraw` would drain the slot's now-
            // different stock and deliver it as the flight's original
            // item. Drop the flight before reserving (the demander
            // re-requests against the new advertisement). Only a
            // cargo-moving flight (`quantity > 0`) can mis-withdraw — every
            // scheduler flight does, so the gate fully covers them.
            Some(_)
                if flight.quantity > 0
                    && seg
                        .port_state()
                        .slot_banks()
                        .slot_item_type(supplier_station, supplier_slot)
                        != Some(flight.item_type) =>
            {
                OutgoingReserveOutcome::ItemTypeMismatch
            }
            Some(_) => {
                let ok = seg.port_state_mut().slot_banks_mut().slot_reserve_outgoing(
                    supplier_station,
                    supplier_slot,
                    flight.quantity,
                );
                debug_assert!(
                    ok,
                    "slot_reserve_outgoing failed after a Some(available) read \
                     (flight {:?}, supplier {:?} slot {:?})",
                    flight.request_id, supplier_station, supplier_slot
                );
                seg.mark_slot_banks_dirty_batch(&[supplier_station]);
                OutgoingReserveOutcome::Reserved
            }
        }
    }

    /// Validate-then-act gate shared by both flight
    /// ingress paths ([`Self::enqueue_flight_events`] and
    /// [`Self::enqueue_outputs`]). Returns the set of `request_id`s to
    /// **reject**: a flight is rejected iff some station it will stamp is
    /// **dead/OOB on a segment this peer holds**,
    /// across all three [`target_station_for`] targets: the owner / energy
    /// station (`flight.src`), the cargo supplier (`Withdraw`), and the
    /// cargo demander (`Deposit`) (the demander is the one easiest to miss
    /// — it is only touched at the future delivery tick, but must be
    /// validated at commit).
    ///
    /// Callers MUST run this **before** committing/stamping a flight so an
    /// invalid-target flight is rejected before dispatch — before the
    /// consumer-side trip-energy stamp + power-drain ledger entry
    /// that a then-dropped flight would otherwise orphan. `is_valid`
    /// provides the true liveness guarantee that a bounds-only
    /// `generation()` read cannot (`generation()` returns `Some` for a
    /// tombstoned-but-in-bounds slot).
    ///
    /// **Scope (deliberately narrow):** this gate only concerns a
    /// dead/OOB *station* on a segment the peer *holds*. A target whose
    /// *segment* is absent is **not** this gate's business — it skips that
    /// target (the flight stays out of the rejected set if no held-segment
    /// station is dead/OOB) and lets the existing downstream handling run
    /// unchanged: the owner reserve's `else { return }` and the
    /// substrate-enqueue loop's `if let Some(segment_arc)` skip. A peer
    /// legitimately need not hold every segment a flight references (e.g. a
    /// cross-world flight on a client subscribed to only one endpoint's
    /// world, or a supplier segment removed mid-flight, which downstream
    /// cleanup expires), so missing segments must keep their prior
    /// behavior; widening this gate to reject them would change that and
    /// is deliberately out of scope.
    ///
    /// On the happy path all targets are present + valid ⇒ the returned
    /// set is empty ⇒ every downstream `slot_banks().generation(idx)`
    /// read returns `Some` and the gate has no effect on the commit.
    ///
    /// **Locking:** targets are bucketed by segment,
    /// so each held segment is locked **once** for all flights' targets on
    /// it — was up to 3 locks per flight (owner/energy + supplier +
    /// demander, even though a PUSH/PULL flight always shares the owner's
    /// segment for two of those). The dev-loud `debug_assert!` tripwire for
    /// a dead/OOB held-segment target fires **after every segment lock is
    /// dropped** (collected into `dead`, asserted in a trailing loop),
    /// preserving the no-poison contract: an assert while a
    /// segment `Mutex` is held would poison it and cascade a spurious
    /// "segment lock poisoned" into the next access. All reads are pure
    /// `&self` and off the memory-bound segment wave.
    fn reject_invalid_flight_targets<'a>(
        core: &Universe,
        flights: impl IntoIterator<Item = &'a FlightInfo>,
    ) -> HashSet<RequestId> {
        // Bucket every (flight, target) pair by the target's segment so
        // each held segment is locked once below.
        let mut targets_per_segment: BTreeMap<SegmentId, Vec<(RequestId, SlotBankId, EffectKind)>> =
            BTreeMap::new();
        for flight in flights {
            for kind in [
                EffectKind::EnergyWithdraw,
                EffectKind::Withdraw,
                EffectKind::Deposit,
            ] {
                let (seg_id, station) = target_station_for(kind, flight);
                targets_per_segment.entry(seg_id).or_default().push((
                    flight.request_id,
                    station,
                    kind,
                ));
            }
        }
        let mut rejected: HashSet<RequestId> = HashSet::new();
        // Dead/OOB held-segment targets, collected so the dev-loud
        // `debug_assert!` fires only AFTER every segment lock is released.
        let mut dead: Vec<(RequestId, SlotBankId, SegmentId, EffectKind)> = Vec::new();
        for (seg_id, targets) in targets_per_segment {
            // Segment absent → not this gate's concern; leave it to the
            // existing owner-`else` / substrate-skip handling (see doc).
            let Some(seg_arc) = core.segment_arc(seg_id) else {
                continue;
            };
            {
                let seg = seg_arc.lock().expect("segment lock poisoned");
                let arrays = seg.port_state().slot_banks();
                for (request_id, station, kind) in targets {
                    if !arrays.is_valid(station) {
                        rejected.insert(request_id);
                        dead.push((request_id, station, seg_id, kind));
                    }
                }
            } // segment lock dropped here, before any `debug_assert!` below
        }
        // Segment present but the station idx is dead/OOB.
        // Loud in dev, fail-soft in release. Fired with NO segment
        // lock held (see the no-poison note in the doc).
        for (request_id, station, seg_id, kind) in dead {
            debug_assert!(
                false,
                "flight {:?} targets a dead/OOB station {:?} on present segment {:?} \
                 (effect {:?}) — the scheduler should only commit against live stations",
                request_id, station, seg_id, kind
            );
        }
        rejected
    }

    /// Single-flight convenience over [`Self::reject_invalid_flight_targets`]
    /// for the per-flight [`Self::enqueue_flight_events`] ingress: returns
    /// `false` iff this flight must be rejected (a target dead/OOB on a
    /// held segment). See that method for the full rationale.
    fn flight_substrate_targets_valid(core: &Universe, flight: &FlightInfo) -> bool {
        Self::reject_invalid_flight_targets(core, std::iter::once(flight)).is_empty()
    }

    /// Populates per-segment apply queues with the per-flight events
    /// derived from `flight`, and inserts the flight into
    /// [`Self::active_flights`]. Owner segment (`src`) always
    /// receives Dispatch + Return events; cargo Pickup / Delivery
    /// routing and timing are mode-aware via [`FlightDirection`].
    ///
    /// Called per-flight from the client wire-ingest (factory-client's
    /// `ingest_drone_outputs`); the server's batched equivalent is
    /// [`Self::enqueue_outputs`]. Idempotent against
    /// duplicate calls only by virtue of `upsert_active_flight`'s
    /// replace semantics; queue insertions are NOT deduped, so
    /// callers must invoke this exactly once per flight.
    ///
    /// **Event-tick contract.**
    ///
    /// * **Pickup** fires on the supplier side when the drone is physically
    ///   at the supplier (distance-based pickup). The supplier
    ///   `reserved_outgoing` is taken at commit and held until that physical
    ///   pickup, so the supplier cache / capacity broadcasts reflect the
    ///   committed inventory across the whole flight-to-supplier window and
    ///   the scheduler can't over-match against the same items:
    ///   * `Push`: owner *is* the supplier, so pickup is at `dispatch_tick`
    ///     — the drone leaves home loaded.
    ///   * `Pull`: the supplier is the far endpoint, so pickup is at
    ///     `dst_arrival_tick` — the drone flies there first, then withdraws.
    ///
    /// * **Delivery** fires on the demander side at the tick the
    ///   drone *physically arrives at the demander with cargo*:
    ///   * `Push`: drone-with-cargo arrives at `dst` at
    ///     `dst_arrival_tick`.
    ///   * `Pull`: drone-with-cargo arrives home at `src` at
    ///     `return_tick`. (For PULL, the drone reached the supplier
    ///     at `dst_arrival_tick` — that's when Pickup logically
    ///     materialised — and only then turns around for the
    ///     return leg.)
    ///
    /// The split fixes a long-standing PULL-direction bug where
    /// the demander appeared to receive cargo at one-way travel
    /// time even though the drone was still flying back. Renderers
    /// can now interpolate the drone's position correctly through
    /// the full round trip on PULL flights.
    pub fn enqueue_flight_events(&mut self, core: &Universe, flight: &FlightInfo) {
        // Past-tick guard. `drain_effects_at(tick)` matches the
        // exact tick only; a flight whose `dispatch_tick` has already
        // passed would strand its queued effects (the `PowerBufferDrain`
        // included) until tick-wrap. Production
        // server scheduling future-stamps via `drone_pipeline_delay ≥ 1`,
        // so this guard only fires under degenerate client/test ingest
        // (e.g. severe lag, or a test fixture using `dispatch_tick: 0`
        // against an already-advanced core). Returning here is safe:
        // there is no partial reservation to roll back yet.
        //
        // **Same-tick enqueue contract**: the guard uses `<`
        // (strict), so a flight with `dispatch_tick == current_tick` is
        // accepted and its substrate effects are enqueued at the
        // current tick. Core drains the substrate queue at the WAVE
        // HEAD (`Segment::apply_due_port_effects`), after every addon's
        // `pre_core` — so any `pre_core` or between-tick enqueue
        // (including the client wire-ingest in
        // `factory-client`) with `dispatch_tick ==
        // current_tick` fires this tick, slice-order-independent. An
        // enqueue from `post_core` is AFTER this tick's wave drain: a
        // same-tick stamp there can never fire — it becomes a stale key
        // that trips the stale-key debug-assert at the next wave drain
        // (`post_core` producers must future-stamp `>= current_tick +
        // 1`; see the `composition` module doc, "The in-wave apply
        // contract").
        if flight.dispatch_tick < core.current_tick() {
            return;
        }

        // Validate-then-act pre-pass: reject this flight up front if
        // any station it
        // will stamp (owner drain / supplier `Withdraw` / demander
        // `Deposit`) is dead/OOB on a segment we hold — no
        // substrate/spatial enqueue, no `active_flights` upsert, no stamp,
        // no `.expect()` panic in release.
        // The helper owns the dev-loud `debug_assert!` and is scoped to
        // held-segment stations only; a target whose *segment* is absent
        // falls through to the existing owner-`else { return }` /
        // substrate-skip handling below (see its doc). Happy path: all
        // valid ⇒ the `generation()` reads further down all return
        // `Some(g)`.
        if !Self::flight_substrate_targets_valid(core, flight) {
            return;
        }

        // Capture the owner station's generation under the owner
        // segment lock (there is no energy reservation to take here
        // since — the server's commit gate + ledger own
        // overcommit prevention, and this per-flight path consumes the
        // flight's already-committed carried stamp). Used by the
        // spatial-side `Dispatch` + `Return` events further
        // down (and by Pass-2 substrate stamping on `flight.src.segment`'s
        // lock). Captured once here so the Dispatch/Return stamps match
        // one consistent read of the owner slot.
        let owner_station_generation: Option<SlotBankGeneration> =
            if let Some(seg_arc) = core.segment_arc(flight.src.segment) {
                let seg = seg_arc.lock().expect("segment lock poisoned");
                let owner_gen = seg
                    .port_state()
                    .slot_banks()
                    .generation(flight.src.local.idx())
                    .unwrap_or_else(|| {
                        // Fail-soft: unreachable here — the pre-pass
                        // already validated the owner live — but keep release
                        // builds panic-free. The ZERO stamp would be skipped by
                        // the apply-side `is_valid` gate on a dead slot.
                        debug_assert!(
                            false,
                            "owner station idx {} OOB at flight commit \
                         (pre-pass should have rejected)",
                            flight.src.local.idx()
                        );
                        SlotBankGeneration::ZERO
                    });
                Some(owner_gen)
            } else {
                // Owner segment absent: in production wire
                // ingress this is the partial-mirror case where the owner
                // endpoint's world is unsubscribed but a NON-owner endpoint
                // world IS held (the per-flight broadcast filter delivers to
                // either-endpoint subscribers). Skip the owner-RESIDENT work
                // — the owner-generation capture above and the
                // `Dispatch`/`Return` spatial scheduler
                // events below (guarded by `segment_spatial.get(&src)`, which
                // is absent here in lockstep with the core segment) — but
                // **fall through** to the per-target held-segment effects: the
                // supplier `Withdraw` + outgoing reserve and the demander
                // `Deposit` + `DeliveryCleanup` all enqueue on whichever target
                // segment this peer DOES hold (each behind its own
                // `if let Some(seg)` / `segment_spatial.get`). That is exactly
                // the server's per-world projection for this segment, so a
                // partially-subscribed mirror (demander-only × PUSH, or
                // supplier-only × PULL) converges per-world instead of dropping
                // the held effect. (If a synthetic/direct caller holds NEITHER
                // endpoint, every per-target guard skips and this is a harmless
                // no-op aside from the unconditional registry upsert.) `None`
                // flags "no owner generation captured"; the only consumer (the
                // owner spatial block) is unreachable when the owner is absent.
                // The pre-pass (`flight_substrate_targets_valid`) validated all
                // HELD targets and skipped the absent owner, so reaching here
                // means the held targets are live. On the SERVER (holds every
                // segment) this
                // branch is unreachable — a removed owner's flights are dropped
                // by the `enqueue_outputs` batch path's `target_never_enqueued`
                // suppression, never per-flight ingest — so server behavior is
                // byte-unchanged.
                None
            };

        // Direction selects which endpoint is supplier vs demander, and the
        // pickup + delivery ticks (distance-based pickup):
        //  - PUSH: owner == supplier (`src`) — the drone picks up at home, so
        //    the withdraw fires at `dispatch_tick`; it delivers at the far
        //    demander on `dst_arrival_tick`.
        //  - PULL: supplier is the FAR endpoint (`dst`) — the drone must fly
        //    there first, so the withdraw fires at `dst_arrival_tick` (when it
        //    physically reaches the supplier), NOT at `dispatch_tick`; it
        //    delivers back at the owner/home (`src`) on `return_tick`.
        // The minimum 1-tick flight leg (network.rs `fulfill_demand`)
        // guarantees `delivery_tick > pickup_tick`, so a bounced withdraw's
        // paired deposit is always still pending for the `post_core` react.
        let (supplier_seg, demander_seg, pickup_tick, delivery_tick) = match flight.direction {
            FlightDirection::Push => (
                flight.src.segment,
                flight.dst.segment,
                flight.dispatch_tick,
                flight.dst_arrival_tick,
            ),
            FlightDirection::Pull => (
                flight.dst.segment,
                flight.src.segment,
                flight.dst_arrival_tick,
                flight.return_tick,
            ),
        };

        // Reserve the supplier's outgoing cargo. Three cases:
        //  - supplier segment ABSENT: do NOT reserve, do NOT reject — the
        //    substrate `Withdraw` enqueue below also skips an absent segment
        //    (`if let Some(seg_arc)`); rejecting here would break the
        //    pre-existing partial-apply behavior the stale-reservation
        //    deadline sweep and the pre-pass's narrow scope rely on
        //    (and a partially-subscribed
        //    client legitimately lacks a segment the server holds).
        //  - supplier segment PRESENT but slot dead/OOB, OR live
        //    `available_to_supply < quantity` (stale supplier-cache
        //    over-commit, since broadcasts are only every
        //    `CAPACITY_BROADCAST_INTERVAL`): drop the flight wholesale
        //    (no substrate/spatial enqueue, no `active_flights` upsert;
        //    nothing to roll back — energy holds no core reservation
        //    since).
        if let Some(supplier_arc) = core.segment_arc(supplier_seg) {
            let outcome = {
                let mut supplier = supplier_arc.lock().expect("segment lock poisoned");
                Self::reserve_flight_outgoing(&mut supplier, flight)
            };
            if outcome != OutgoingReserveOutcome::Reserved {
                // The supplier lock is released here (the block above ended),
                // so the `debug_assert!` below cannot poison it (the
                // no-poison contract). `Insufficient` is EXPECTED — a belt
                // drained the
                // live slot between the periodic capacity broadcasts, so the
                // scheduler committed against stale availability; drop the
                // flight quietly (the demander re-requests next broadcast, its
                // `reserved_incoming` self-corrects via the stale-reservation
                // timeout).
                // `InvalidSlot` is the slot-level tripwire (a dead/OOB slot on
                // a held segment the pre-pass does not catch).
                debug_assert!(
                    outcome != OutgoingReserveOutcome::InvalidSlot,
                    "supplier slot dead/OOB on a held segment at outgoing reserve \
                     (the pre-pass validates the station, not the slot) — flight {:?}",
                    flight.request_id
                );
                return;
            }
        }

        // The substrate queue carries only `{EnergyWithdraw,
        // Withdraw, Deposit}` (substrate vocab). The Return-tick
        // reservoir mutation rides
        // the spatial-side scheduler queue (no substrate side), and
        // the dispatch-tick reservoir decrement also rides spatial —
        // only the energy debit stays on the substrate
        // (`PowerBufferDrain`).
        //
        // Pre-aggregate per-segment substrate events so each distinct
        // segment takes its `Mutex<Segment>` exactly once. Order
        // within a segment is preserved by insertion order — substrate
        // emissions land before the same-tick agent-side dispatch
        // reservoir mutation (the substrate drain runs first; see the
        // due-effect drain in `pre_core`).
        let mut substrate_per_segment: BTreeMap<SegmentId, Vec<(Ticks, EffectKind)>> =
            BTreeMap::new();
        // Dispatch-tick on src segment: the trip-energy drain — only
        // for a POWERED flight (a committed stamp aboard). An unpowered
        // trip (`power_source == NONE` ⇔ `energy_cost == 0`) enqueues
        // no drain at all: there is no buffer to debit and a zero drain
        // would only add hashed queue bytes.
        if !flight.power_source.is_none() {
            substrate_per_segment
                .entry(flight.src.segment)
                .or_default()
                .push((flight.dispatch_tick, EffectKind::EnergyWithdraw));
        }
        // Pickup-tick on supplier: substrate cargo withdraw. PUSH picks up at
        // home (`dispatch_tick`); PULL picks up at the far supplier on arrival
        // (`dst_arrival_tick`) — distance-based pickup.
        substrate_per_segment
            .entry(supplier_seg)
            .or_default()
            .push((pickup_tick, EffectKind::Withdraw));
        // Delivery-tick on demander: substrate cargo deposit.
        substrate_per_segment
            .entry(demander_seg)
            .or_default()
            .push((delivery_tick, EffectKind::Deposit));

        for (seg_id, events) in substrate_per_segment {
            if let Some(seg_arc) = core.segment_arc(seg_id) {
                let mut seg = seg_arc.lock().expect("segment lock poisoned");
                let port_state = seg.port_state_mut();
                for (tick, kind) in events {
                    // Capture the target station's generation
                    // INSIDE this segment lock so the stamp matches the
                    // slot we're about to enqueue against. The target
                    // station for this `kind` is on `seg_id` by
                    // construction (substrate_per_segment was keyed by
                    // it).
                    let (target_seg, target_station) = target_station_for(kind, flight);
                    debug_assert_eq!(
                        target_seg, seg_id,
                        "enqueue routing mismatch: kind {:?} targets {:?}, bucket {:?}",
                        kind, target_seg, seg_id
                    );
                    let station_generation = port_state
                        .slot_banks()
                        .generation(target_station.idx())
                        .unwrap_or_else(|| {
                            // Fail-soft: unreachable (pre-pass
                            // validated this target live); release-safe.
                            // A ZERO stamp is skipped by the apply-side
                            // `is_valid` gate on a dead slot anyway.
                            debug_assert!(
                                false,
                                "target station idx {} OOB at enqueue time \
                                 (pre-pass should have rejected)",
                                target_station.idx()
                            );
                            SlotBankGeneration::ZERO
                        });
                    port_state.enqueue_effect(
                        tick,
                        EnqueuedEffect {
                            correlation: flight.request_id,
                            effect: core_effect_for(kind, flight, station_generation),
                        },
                    );
                }
            }
        }

        // Spatial-side scheduler events on `flight.src.segment` (the
        // owner). Dispatch reservoir decrement at dispatch_tick; Return
        // reservoir increment + wake at return_tick — the
        // agent-domain half of the flight's events.
        // Stamp `owner_station_generation`
        // (captured above under the owner segment lock) so apply
        // silently skips on owner-station ABA.
        if let Some(spatial_mut) = self.segment_spatial.get(&flight.src.segment) {
            let mut spatial = spatial_mut.lock().expect("spatial lock poisoned");
            // The owner segment is held (its `segment_spatial` entry exists
            // ⇔ its core segment exists, the lockstep invariant), so Pass-1
            // captured the owner generation above. `None` only arises on the
            // owner-absent partial-mirror path, which cannot reach
            // this block.
            let owner_station_generation = owner_station_generation
                .expect("owner segment held implies generation captured in Pass-1 reserve");
            spatial.enqueue_scheduler_event(
                flight.dispatch_tick,
                SchedulerApplyEvent {
                    correlation: flight.request_id,
                    kind: SchedulerEventKind::Dispatch {
                        owner: PortId {
                            bank: flight.src.local,
                            slot: SlotId(0),
                        },
                        station_generation: owner_station_generation,
                        mode: flight.transport_mode,
                    },
                },
            );
            spatial.enqueue_scheduler_event(
                flight.return_tick,
                return_scheduler_event(
                    flight.request_id,
                    flight.src.local,
                    flight.transport_mode,
                    owner_station_generation,
                ),
            );
        }

        // Pair the substrate `PortDeposit` with a
        // drone-private `DeliveryCleanup` on the demander segment's
        // `scheduler_apply_queue` at the same delivery tick. The
        // cleanup carries the demander port (== the `PortDeposit`'s
        // `port` by construction; `compose_delivery_cleanup` uses the
        // same per-direction `(dst, dst_slot)` / `(src, src_slot)`
        // table as `core_effect_for(Deposit, flight)`). Wherever the
        // demander's core segment is held, a committed flight implies
        // a live paired spatial entry (demand-gen ran there); the
        // `debug_assert!` is that pairing tripwire. A
        // partially-subscribed mirror that lacks the demander segment
        // entirely (the per-flight broadcast filter ships flights to
        // clients covering EITHER endpoint world) skips the cleanup by
        // design — same fail-soft as the substrate-deposit skip above.
        let (demander_seg, delivery_tick_for_cleanup, cleanup_event) =
            compose_delivery_cleanup(flight);
        debug_assert!(
            self.segment_spatial.contains_key(&demander_seg)
                || core.segment_arc(demander_seg).is_none(),
            "DeliveryCleanup enqueue: demander_seg {:?} has a live core segment but no \
             spatial entry — the core/spatial pairing is broken",
            demander_seg,
        );
        if let Some(spatial_mut) = self.segment_spatial.get(&demander_seg) {
            let mut spatial = spatial_mut.lock().expect("spatial lock poisoned");
            // A committed flight extends the demander's
            // pending deadline to delivery + slack (message-loss sweep
            // stays silent for long flights). Same call on the server
            // batch path — lockstep-symmetric.
            spatial.note_delivery_cleanup_enqueued(delivery_tick_for_cleanup, &cleanup_event);
            spatial.enqueue_scheduler_event(delivery_tick_for_cleanup, cleanup_event);
        }

        // Render registry.
        self.upsert_active_flight(*flight);
    }

    /// Returns every pending [`CancelOp`] whose apply will
    /// touch `world_id`'s segments. Used by the per-world resync path:
    /// subscribe-driven resync skips `SendUniverseContext` (which
    /// carries the universe-wide map), so the per-world subset rides
    /// `WorldSnapshotBundle` instead.
    ///
    /// An entry "touches" `world_id` when:
    ///   - `demander_segment.world == world_id`, OR
    ///   - the op's emission-composed flight ref has a `src_segment`
    ///     or `dst_segment` belonging to `world_id` (the apply path
    ///     sweeps both endpoints; both clients need the entry).
    ///
    /// Derives `touches_via_flight` from the
    /// **self-contained `CancelOp.flight`**, NOT the render-only
    /// `active_flights` registry. This makes the per-world resync
    /// carrier GC-independent: at `drone_pipeline_delay ≥ 6` a
    /// still-pending op whose flight's render entry was already GC'd
    /// is still routed to the non-demander endpoint world.
    /// AgedOut (`flight == None`) ⇒
    /// `touches_via_flight = false` (no flight to route by).
    pub fn pending_demand_expired_applies_touching_world(
        &self,
        core: &Universe,
        world_id: WorldId,
    ) -> Vec<CancelOp> {
        let mut out: Vec<CancelOp> = Vec::new();
        for entries in self.pending_demand_expired_applies.values() {
            for cancel in entries {
                let demander_world = core.world_for_segment(cancel.demander_segment);
                let touches_via_demander = demander_world == Some(world_id);
                let touches_via_flight = cancel.flight.is_some_and(|f| {
                    core.world_for_segment(f.src_segment) == Some(world_id)
                        || core.world_for_segment(f.dst_segment) == Some(world_id)
                });
                if touches_via_demander || touches_via_flight {
                    out.push(*cancel);
                }
            }
        }
        out
    }

    /// Extracts the per-segment
    /// `SegmentSpatialState` for every segment routed to `world_id`,
    /// for the per-world resync bundle (`SpatialWorldBundle.
    /// segment_spatial_touching_world`).
    ///
    /// Built by scanning `segment_to_world` filtered to `world_id` —
    /// **the identical filter and ascending-`SegmentId` order as
    /// `factory_server::build_world_snapshot_bundle`'s `segments`
    /// builder**, so the bundle's `segments` and
    /// `segment_spatial_touching_world` are consistently ordered.
    /// Mirrors [`Self::pending_demand_expired_applies_touching_world`].
    pub fn segment_spatial_touching_world(
        &self,
        core: &Universe,
        world_id: WorldId,
    ) -> Vec<(SegmentId, SegmentSpatialState)> {
        assert!(
            self.pending_drone_demand_expirations.is_empty() && core.structural_log_is_empty(),
            "SpatialSim::segment_spatial_touching_world called mid-tick — \
             mutation apply populated the drone-cleanup buffer / structural \
             log but `tick()` has not yet drained + consumed it. This \
             per-world resync-bundle capture clones `SegmentSpatialState` \
             (incl. `pending_requests`), which the deferred \
             `consume_structural` retains for a removed station \
             (see `SpatialSim::spatial_snapshot`'s \
             guard for the full rationale). Bundles are only valid \
             between ticks; call `tick()` before building a resync bundle."
        );
        core.segment_to_world()
            .iter()
            .filter(|(_, wid)| **wid == world_id)
            .map(|(id, _)| (*id, self.segment_spatial_clone_or_seeded(*id)))
            .collect()
    }

    /// Returns the per-segment scheduler-facing spatial state for
    /// locking, or `None` if no segment with `id` is registered.
    /// Raw inspection accessor, parallel to [`Universe::segment`].
    ///
    /// The `debug_assert!` checks the **`SpatialSim` half** of the
    /// run-before-capture contract only (`pending_drone_demand_expirations`).
    /// Unlike the serialized-capture surfaces (`spatial_snapshot` /
    /// `spatial_universe_context` / `segment_spatial_touching_world`,
    /// which `assert!` the split predicate incl. `core.structural_log_is_empty()`),
    /// this raw accessor **never feeds `state_hash`/save/wire** — it is
    /// not a byte-identity surface, so it is a debug-time contract
    /// tripwire, not a release guard, and threading `core` through it
    /// solely for the structural-log half is unwarranted (the
    /// structural-log half is enforced by the per-commit
    /// structural-log drain in `SpatialSim::commit_segment_batch_paired`
    /// + the serialized-capture `assert!`s).
    pub fn segment_spatial(&self, id: SegmentId) -> Option<&Mutex<SegmentSpatialState>> {
        debug_assert!(
            self.pending_drone_demand_expirations.is_empty(),
            "SpatialSim::segment_spatial(id) raw-accessor read mid-tick — \
             mutation apply populated the drone-cleanup buffer but \
             `tick()` has not yet drained + consumed it; a lock here \
             would observe pre-consume `pending_requests` for a removed \
             station (see \
             `SpatialSim::spatial_snapshot`'s guard). Production reaches \
             `segment_spatial` via direct field access inside `tick()` \
             strictly after the per-commit `consume_structural` drain \
             (tail of `commit_segment_batch_paired`); \
             this `pub` accessor is inspection-only and must observe \
             between-tick state — call `tick()` first. `debug_assert` \
             (not `assert`): unlike the serialized capture surfaces this \
             raw accessor never feeds `state_hash`/save/wire, so it is a \
             debug-time contract tripwire, not a byte-identity release \
             guard."
        );
        self.segment_spatial.get(&id)
    }

    /// Applies a [`BouncedRedeposit`]: enqueues the carry-home
    /// redirect `PortDeposit` onto `origin_seg`'s `effect_apply_queue` at
    /// `op.at_tick`, **iff this peer holds `origin_seg`**. The single
    /// enqueue path shared by the server (its local enqueue during the
    /// `post_core` deposit-bounce react) and every client mirror (its wire
    /// ingest), so both enqueue a **byte-identical** `EnqueuedEffect`
    /// (`correlation` + `station_generation` carried in the op) and their
    /// `state_hash` stays in lockstep.
    ///
    /// `&self`: it mutates only the target core segment through its
    /// interior `Arc<Mutex<Segment>>`, never `SpatialSim` state — so a
    /// shared borrow suffices (the client ingest holds `&mut SpatialSim`
    /// elsewhere). A partial mirror that does not hold `origin_seg` skips
    /// silently (the redirect is enqueued wherever the owner world is
    /// materialized; per-world delivery guarantees an owner-world
    /// subscriber receives the op). `op.at_tick` is future-stamped by the
    /// server (`>= decide_tick + 1`), so the enqueue is never a stale key.
    pub fn apply_bounced_redeposit(&self, core: &Universe, op: &BouncedRedeposit) {
        let Some(seg_arc) = core.segment_arc(op.origin_seg) else {
            return; // origin segment not held on this peer — partial mirror
        };
        let mut seg = seg_arc.lock().expect("segment lock poisoned");
        seg.port_state_mut().enqueue_effect(
            op.at_tick,
            EnqueuedEffect {
                correlation: op.correlation,
                effect: CoreEffect::PortDeposit {
                    port: CorePort {
                        segment: op.origin_seg,
                        port: PortId {
                            bank: op.station,
                            slot: op.slot,
                        },
                    },
                    bank_generation: op.station_generation,
                    item: op.item,
                    qty: op.qty,
                },
            },
        );
    }

    /// Composes the **carry-home** redirect for a `Converted` PUSH
    /// candidate, or `None` if the cargo will not be aboard (never-enqueued
    /// / the B′ withdraw-swept-before-pickup no-op) or the owner slot is
    /// already gone. `&self` (reads core segments only) — the caller only
    /// **stages** the returned op in `pending_carry_home`; the local enqueue
    /// and broadcast happen later, in `react_to_deposit_bounces` (post_core),
    /// in the correlation-sorted order shared with the wire.
    ///
    /// **Cargo (will be) aboard** needs both an enqueued, not-yet-delivered
    /// `PortDeposit` — which excludes a never-enqueued flight, since carrying
    /// that home would deposit `qty` the supplier never withdrew = duplication
    /// — AND that the paired `PortWithdraw` fires
    /// **before** the `Converted` cancel sweeps it. The withdraw fires at its
    /// enqueued `dispatch_tick`; the cancel sweeps `[Withdraw]` at
    /// `apply_at_tick = now + drone_pipeline_delay`. So it's aboard iff the
    /// withdraw has already fired (**B**) or is still pending at a tick `<
    /// apply_at_tick` (**B″**, the pickup-boundary — recovered because the
    /// owner survives); pending at/after the sweep is **B′**
    /// (swept before pickup, nothing to carry). Predicting the pickup (not
    /// merely observing "already fired") is what recovers B″.
    ///
    /// Reuses the `BouncedRedeposit`: future-stamps `at_tick =
    /// max(new_return_tick, now + 1)` (serial-tick-safe; the min-1-tick
    /// leg already guarantees `new_return_tick > now`) and reads the owner
    /// generation as the ABA stamp, gated on `is_valid` (a removed owner →
    /// `None`; the drop is then caught by the removal cleanup should the supplier be
    /// removed inside the redirect window).
    fn compose_carry_home(
        &self,
        core: &Universe,
        current_tick: Ticks,
        cand: &CarryHomeRedeposit,
    ) -> Option<BouncedRedeposit> {
        // Cargo aboard (or WILL be aboard)? Two conditions:
        // 1. An enqueued, not-yet-delivered `PortDeposit` — excludes a
        //    never-enqueued flight (whose withdraw also never fires, so
        //    carrying it home would duplicate `qty`).
        let deposit_pending = core.segment_arc(cand.demander_segment).is_some_and(|arc| {
            arc.lock()
                .expect("segment lock poisoned")
                .port_state()
                .has_pending_effect(cand.correlation, &[EffectKind::Deposit])
        });
        if !deposit_pending {
            return None; // never-enqueued / already delivered — nothing aboard
        }
        // 2. The pickup happens before the `Converted` cancel sweeps its
        //    withdraw. The withdraw fires at its enqueued tick
        //    (`dispatch_tick`); the cancel sweeps `[Withdraw]` at
        //    `apply_at_tick = current + drone_pipeline_delay`. So it's aboard
        //    iff the withdraw has ALREADY fired (`None`) — the "B" case — OR it
        //    is still pending at a tick strictly before the sweep — the "B″"
        //    pickup-boundary case. Pending at/after the sweep ⇒ it is swept
        //    before firing (the "B′" no-pickup case) ⇒ nothing to carry.
        //    Predicting (rather than only observing "already fired") recovers
        //    B″ instead of losing recoverable cargo (the
        //    owner survives by `Converted`'s definition, so a drop would be
        //    strictly worse than a carry-home).
        let apply_at_tick = current_tick.wrapping_add(self.drone_pipeline_delay);
        let withdraw_tick = core.segment_arc(cand.origin_seg).and_then(|arc| {
            arc.lock()
                .expect("segment lock poisoned")
                .port_state()
                .pending_effect_tick(cand.correlation, &[EffectKind::Withdraw])
        });
        let will_be_aboard =
            withdraw_tick.is_none_or(|w| factory_types::tick_is_after(apply_at_tick, w));
        if !will_be_aboard {
            return None; // B′ — the withdraw is swept before it fires
        }
        // Owner (supplier) is alive by `Converted`'s definition; read its
        // current generation as the redirect's ABA stamp — but only if the
        // owner slot is still LIVE (`generation` returns `Some` for a
        // tombstoned-but-in-bounds slot, so gate on `is_valid` first, as
        // `react_to_deposit_bounces` does).
        let station_generation = core.segment_arc(cand.origin_seg).and_then(|arc| {
            let seg = arc.lock().expect("segment lock poisoned");
            let arrays = seg.port_state().slot_banks();
            if arrays.is_valid(cand.station) {
                arrays.generation(cand.station.idx())
            } else {
                None
            }
        })?;
        Some(BouncedRedeposit {
            correlation: cand.correlation,
            origin_seg: cand.origin_seg,
            station: cand.station,
            slot: cand.slot,
            item: cand.item,
            qty: cand.qty,
            station_generation,
            at_tick: tick_later(cand.new_return_tick, current_tick.wrapping_add(1)),
        })
    }

    /// Server-authoritative reaction to this tick's core deposit bounces,
    /// run from `post_core` after the scheduler barrier (the
    /// server holds every segment + the `active_flights` registry). For
    /// each [`DepositBounce`] drained from the demander segment's
    /// transient log:
    ///
    /// * **PUSH original deposit** (the bounce landed at the non-owner
    ///   demander) → **carry-home redirect**: enqueue a `PortDeposit` back
    ///   into the flight's owner slot (the supplier the cargo came from)
    ///   and broadcast a [`BouncedRedeposit`] so owner-world peers enqueue
    ///   the identical effect. The cargo rides home on the return leg the
    ///   drone was already flying.
    /// * **PULL original deposit** (the bounce landed at the owner/home),
    ///   **PUSH re-bounce** (the redirect's owner slot was also retyped —
    ///   the bounce port equals the owner port), a **missing flight**, or
    ///   a **dead owner slot** → **drop**: emit an observational
    ///   [`CargoDropped`] (no hashed effect — the drop is deterministic by
    ///   omission on every peer). The notification is keyed on the bounce's
    ///   own `(segment, station)` — the owner/home for a PULL bounce or a PUSH
    ///   re-bounce, or the demander where the bounce was detected for a PUSH
    ///   original whose redirect could not complete (dead owner / missing
    ///   flight) — so it needs no flight row.
    ///
    /// The owner-port comparison (`FlightInfo.src` is always the owner,
    /// `src_slot` its slot) is the discriminator: a deposit fires at the
    /// non-owner `dst` only for PUSH, so a bounce away from the owner port
    /// uniquely identifies a redirectable PUSH original; everything else
    /// drops, which also bounds the recursion to one hop.
    fn react_to_deposit_bounces(
        &mut self,
        core: &Universe,
        current_tick: Ticks,
        mut bounces: Vec<(SegmentId, DepositBounce)>,
    ) {
        // Determinism: `bounce_sink` was filled in non-deterministic
        // worker-grab order by the parallel post-gen visit. Sort by the
        // per-flight `correlation` (a `RequestId`, unique per flight ⇒ a total
        // order over this tick's bounces) so the redirect enqueue order — and
        // hence the hashed `effect_apply_queue` Vec order when two redirects
        // share one `(origin_seg, at_tick)` bucket — is reproducible across
        // runs and the sequential-vs-parallel parity oracle. The same sort
        // pins the (observational) `cargo_dropped`/`bounced_redeposits` wire
        // order. (Mirrors the post-gen visit's "sort before hashing" rule.)
        bounces.sort_by_key(|(_, b)| b.correlation);
        let mut redeposits: Vec<BouncedRedeposit> = Vec::new();
        let mut drops: Vec<CargoDropped> = Vec::new();
        for (bounce_seg, bounce) in bounces {
            // Resolve the bounced flight (copy `FlightInfo` out — it is `Copy`
            // — so the `active_flights` shared borrow ends before the `&mut
            // self` field writes after the loop). The server holds every
            // flight; the registry entry survives until `return_tick` (+
            // margin). Since the registry is keyed by the unique
            // `CoreCorrelationId`, so this is a direct O(log n) lookup.
            let redirect = self
                .active_flights
                .get(&bounce.correlation)
                .map(|af| af.flight)
                .filter(|flight| {
                    // Redirect only a PUSH original deposit (bounce at the
                    // non-owner demander). PULL (bounce at owner) and a PUSH
                    // re-bounce (bounce port == owner port) drop.
                    flight.direction == FlightDirection::Push
                        && (bounce_seg, bounce.bank, bounce.slot)
                            != (flight.src.segment, flight.src.local, flight.src_slot)
                });
            if let Some(flight) = redirect {
                let origin_seg = flight.src.segment; // owner segment
                // Read the owner station's current generation (the ABA stamp
                // the redirect carries) — but ONLY if the owner slot is still
                // LIVE. `generation(idx)` returns `Some` even for a
                // tombstoned-but-in-bounds slot, so gate on `is_valid` first:
                // redirecting to a dead owner would silently ABA-skip at apply
                // (lost cargo, no notification). A dead owner falls through to
                // a drop instead, conserving the invariant.
                let owner_gen = core.segment_arc(origin_seg).and_then(|arc| {
                    let seg = arc.lock().expect("segment lock poisoned");
                    let arrays = seg.port_state().slot_banks();
                    if arrays.is_valid(flight.src.local) {
                        arrays.generation(flight.src.local.idx())
                    } else {
                        None
                    }
                });
                if let Some(station_generation) = owner_gen {
                    // Future-stamp ONCE (`later(return arrival, now + 1)`,
                    // serial-tick-safe); a 0-tick return leg would otherwise
                    // make the redirect same-tick and diverge (server enqueue
                    // stale, client ingest fires). Local enqueue + the op share
                    // this value.
                    let at_tick = tick_later(flight.return_tick, current_tick.wrapping_add(1));
                    let op = BouncedRedeposit {
                        correlation: bounce.correlation,
                        origin_seg,
                        station: flight.src.local,
                        slot: flight.src_slot,
                        item: bounce.item,
                        qty: bounce.qty,
                        station_generation,
                        at_tick,
                    };
                    // Collect only — the local enqueue happens AFTER the
                    // merge-sort below (with the carry-homes), so the
                    // server enqueues onto its `effect_apply_queue` in the
                    // identical correlation-sorted order the wire carries and
                    // the client applies. Enqueuing here (pre-sort) would put a
                    // same-bucket pair in producer order on the server but
                    // correlation order on the client.
                    redeposits.push(op);
                    continue;
                }
                // Owner slot dead/OOB (removal since dispatch) — fall through
                // to drop.
            }
            // Drop: emit the observational notification keyed on the bounce
            // site. That is the owner station for a PULL bounce and a PUSH
            // re-bounce; for a PUSH original whose redirect could not complete
            // (owner dead/OOB, or the flight is gone) it is the demander where
            // the bounce was detected — the only live reference left.
            if let Some(world) = core.world_for_segment(bounce_seg) {
                drops.push(CargoDropped {
                    correlation: bounce.correlation,
                    world,
                    station: SlotBankRef::new(bounce_seg, bounce.bank),
                    item: bounce.item,
                    qty: bounce.qty,
                });
            }
        }
        // Merge the station-removal carry-homes (composed +
        // staged at the between-tick removal cleanup) with this tick's
        // retype redirects, then sort the combined set by `correlation` (a
        // total order: a flight is retyped XOR removed in a tick, so the two
        // producers never share a correlation).
        redeposits.append(&mut self.pending_carry_home);
        redeposits.sort_by_key(|r| r.correlation);
        // Enqueue ALL redirects locally NOW — in this final correlation-sorted
        // order, the SAME order the wire carries and the client applies at its
        // (single, post-flights) `bounced_redeposits` ingest. Both peers thus
        // build a byte-identical `effect_apply_queue` bucket `Vec` even when
        // two redirects share one `(origin_seg, at_tick)` bucket. Doing the
        // local enqueue HERE (post_core, after the wave + after this tick's
        // flight-effect enqueues) — not at the between-tick cleanup — also
        // pins the carry-home to the exact lockstep position of a retype
        // redirect (the proven-correct reference): the client never enqueues
        // a redirect before a normal flight effect, so neither does the
        // server. The redirect's `at_tick` is future (`>= now + 1`), so this
        // post-wave enqueue is never a stale key.
        for op in &redeposits {
            self.apply_bounced_redeposit(core, op);
        }
        self.last_bounced_redeposits = redeposits;
        // Merge the station-removal drops (staged this tick at
        // the between-tick removal cleanup and the pre_core cancel apply) with
        // this tick's deposit-bounce drops, then sort by `correlation` so
        // the combined `cargo_dropped` wire vector is reproducible regardless
        // of producer order (the standing determinism rule). react ASSIGNS
        // `last_cargo_dropped`, so it holds only this tick's drops and the
        // `pending_cargo_dropped` drain shares that reset-each-tick invariant.
        drops.append(&mut self.pending_cargo_dropped);
        drops.sort_by_key(|d| d.correlation);
        self.last_cargo_dropped = drops;
    }

    /// Applies a [`WithdrawBounceSweep`]: sweeps the paired pending
    /// `PortDeposit` (by `correlation`) from `demander_seg`'s effect queue,
    /// **iff this peer holds `demander_seg`**. The single sweep path shared by
    /// the server (its `post_core` withdraw-bounce react) and every client
    /// mirror (its wire ingest), so both remove the identical future-keyed
    /// effect at the same tick `T` — keeping `state_hash` in lockstep.
    ///
    /// `&self`: mutates only the target core segment through its interior
    /// `Arc<Mutex<Segment>>`. The mask is `[Deposit]` only (no
    /// `PowerBufferDrain`, so no queued drain to sweep — the
    /// `#[must_use]` contract concerns that case), and the demander's
    /// `reserved_incoming` is released independently by the flight's per-delivery
    /// `DeliveryCleanup` (untouched by this core sweep). A partial mirror that
    /// doesn't hold `demander_seg` never enqueued the deposit, so the sweep is a
    /// no-op there.
    ///
    /// **Demander re-wake.** Sweeping the deposit removes the wake the demander
    /// relied on (`PortDeposit` → `wake_station`). If a deposit was actually
    /// swept, schedule the demander to wake at `op.deliver_tick` (the
    /// per-delivery cleanup tick, when its `reserved_incoming` is released) so it
    /// re-requests — else a still-hungry PUSH demander silently stalls. `min`-wins
    /// `schedule_wake` so it's a harmless no-op for PULL (already re-woken by
    /// `Return`) or when an earlier wake is pending. The wake state is hashed, so
    /// scheduling it here — the shared server-react / client-ingest path — keeps
    /// both peers in lockstep. Lock order: core segment then spatial (sequential,
    /// the core lock is released first).
    pub fn apply_withdraw_bounce_sweep(&self, core: &Universe, op: &WithdrawBounceSweep) {
        let Some(seg_arc) = core.segment_arc(op.demander_seg) else {
            return; // demander segment not held on this peer — partial mirror
        };
        let swept = {
            let mut seg = seg_arc.lock().expect("segment lock poisoned");
            seg.port_state_mut()
                .sweep_effects(op.correlation, &[EffectKind::Deposit])
        };
        if !swept.is_empty()
            && let Some(spatial_arc) = self.segment_spatial.get(&op.demander_seg)
        {
            spatial_arc
                .lock()
                .expect("spatial lock poisoned")
                .station_index_mut()
                .schedule_wake(op.demander_station, op.deliver_tick);
        }
    }

    /// Server-authoritative reaction to this tick's core withdraw bounces,
    /// run from `post_core` after the scheduler barrier. A withdraw
    /// bounce (supplier slot retyped before the distance-based pickup) means no
    /// cargo was picked up, but the paired `PortDeposit` is still pending (a
    /// strictly-future tick, by the min 1-tick leg). Sweep that deposit on both
    /// peers so it cannot fabricate phantom cargo, and broadcast the op.
    ///
    /// Bounces arrive in non-deterministic worker-grab order; sort by
    /// `correlation` (unique per flight) so the local sweep order and the wire
    /// op order are reproducible. The flight's
    /// demander (segment + station) and the swept deposit's delivery tick are
    /// recovered from `active_flights`: PUSH delivers at the far demander
    /// (`dst`) on `dst_arrival_tick`, PULL at the owner/home (`src`) on
    /// `return_tick`. The op carries them so both peers sweep the deposit AND
    /// schedule the demander's re-request wake identically (see
    /// [`Self::apply_withdraw_bounce_sweep`]).
    fn react_to_withdraw_bounces(&mut self, core: &Universe, mut bounces: Vec<CoreCorrelationId>) {
        bounces.sort_unstable();
        let mut sweeps: Vec<WithdrawBounceSweep> = Vec::new();
        for correlation in bounces {
            let demander = self.active_flights.get(&correlation).map(|af| {
                let f = &af.flight;
                match f.direction {
                    FlightDirection::Push => (f.dst.segment, f.dst.local, f.dst_arrival_tick),
                    FlightDirection::Pull => (f.src.segment, f.src.local, f.return_tick),
                }
            });
            let Some((demander_seg, demander_station, deliver_tick)) = demander else {
                // A withdraw bounce fires at pickup, well before the flight's
                // return — so the flight is always live in `active_flights`.
                // The post_core partition already routed construction-owned
                // correlations to their own react, so reaching here means the
                // bounce is unknown to BOTH consumers. Defensive: if it is
                // somehow flightless, the paired deposit would phantom; loud
                // in debug, skip in release.
                debug_assert!(
                    false,
                    "withdraw bounce correlation {correlation:?} has no active flight \
                     (unknown to both the logistics registry and the construction \
                     material lines)"
                );
                continue;
            };
            let op = WithdrawBounceSweep {
                correlation,
                demander_seg,
                demander_station,
                deliver_tick,
            };
            // Sweep locally through the SAME path the client wire ingest uses,
            // then broadcast the op.
            self.apply_withdraw_bounce_sweep(core, &op);
            sweeps.push(op);
        }
        self.last_withdraw_sweeps = sweeps;
    }

    /// Schedules a self-contained [`CancelOp`] for
    /// application at `op.apply_at_tick`. The demander's
    /// segment + the emission-composed flight ref are carried inside
    /// the op, so no `active_flights` lookup is needed at apply.
    pub fn queue_cancel(&mut self, op: CancelOp) {
        self.pending_demand_expired_applies
            .entry(op.apply_at_tick)
            .or_default()
            .push(op);
    }

    /// Drains and applies every queued [`CancelOp`] whose
    /// `apply_at_tick` matches `current_tick`. Called from the segment
    /// pre-phase before any flight events fire, so cancellations
    /// always sweep stale queued events first. Each op is already
    /// self-contained ⇒ `cancel()` is called
    /// directly, with **no** `active_flights` read.
    pub fn apply_due_demand_expirations(&mut self, core: &Universe, current_tick: Ticks) {
        // Stale-key check: every key strictly before the current
        // tick (serial tick order, `tick_is_after` — wrap-safe) must
        // already have been applied — a remaining earlier key is a
        // CancelOp that can never fire (each apply pass removes only
        // its own key). `queue_cancel` does not validate
        // `apply_at_tick`, so this is the debug-time detector for a
        // past-stamped wire-ingest op or a missed per-tick apply pass.
        debug_assert!(
            !self
                .pending_demand_expired_applies
                .keys()
                .any(|k| factory_types::tick_is_after(current_tick, *k)),
            "stale pending_demand_expired_applies entry before tick {current_tick} (first \
             stale: {:?}) — a CancelOp was queued for a tick whose apply pass already ran \
             and can never fire (past-stamped wire ingest, or a missed per-tick apply).",
            self.pending_demand_expired_applies
                .iter()
                .find(|(k, _)| factory_types::tick_is_after(current_tick, **k))
                .map(|(k, v)| (*k, v.len()))
        );
        let due = self
            .pending_demand_expired_applies
            .remove(&current_tick)
            .unwrap_or_default();
        for op in due {
            self.cancel(core, op);
        }
    }

    /// Wire-stable / synchronous-test cancellation ingress.
    /// Idempotent against missing flight-registry entries.
    ///
    /// Composes the **self-contained**
    /// [`CancelOp`] from the wire-typed [`DemandExpired`] **plus the
    /// caller-installed `active_flights` entry** (the flight ref the
    /// op carries), then applies the generic cancel lane via
    /// [`Self::cancel`] (which itself never reads `active_flights`).
    /// This is an *ingress-only, synchronous* read — never a
    /// drain-time post-enqueue read. The server
    /// scheduler/cleanup path composes at emission from `FlightArrays`
    /// ([`crate::network::DroneNetwork::cleanup_for_removed_station`]);
    /// the wire client receives the already-self-contained op on the
    /// `DroneSegmentOutputs`/resync carriers.
    /// For a synchronous caller that `upsert_active_flight`s then
    /// calls this with no intervening tick, the
    /// read returns exactly that entry. AgedOut
    /// (`flight_id == FlightId::NONE`) ⇒ `flight: None` ⇒ `cancel`'s
    /// step-2 return.
    pub fn apply_demand_expired(&mut self, core: &Universe, expired: &DemandExpired) {
        let flight = self
            .active_flights
            .get(&expired.request_id)
            .map(|af| CancelFlightRef {
                src_segment: af.flight.src.segment,
                dst_segment: af.flight.dst.segment,
                src_station: af.flight.src.local,
                transport_mode: af.flight.transport_mode,
                direction: af.flight.direction,
            });
        self.cancel(
            core,
            CancelOp {
                correlation: expired.request_id,
                network_id: expired.network_id,
                flight_id: expired.flight_id,
                demander_segment: expired.demander_segment,
                disposition: expired.disposition,
                apply_at_tick: expired.apply_at_tick,
                flight,
                // Synchronous ingress: the caller upserted the flight
                // (or it's AgedOut) — never a pending-decided target.
                target_never_enqueued: false,
            },
        );
    }

    /// Generic cancel-lane apply (the [`CancelOp`] consumer). Applies a
    /// cancellation in six ordered steps
    /// against the generic per-segment effect queues:
    ///
    /// 1. release the demander's correlated `pending_request` (clear
    ///    `reserved_incoming` + wake the station) — skipped for
    ///    `OwnerKilledReturning`; the wake is **conditional** on a
    ///    pending request actually existing;
    /// 2. `AgedOut` stops here (no flight);
    /// 3. pick sweep segments from the **self-contained**
    ///    `op.flight` ref (src/dst), else the demander segment alone
    ///    (no `active_flights` read);
    /// 4. sweep the disposition's substrate AND spatial kind-masks for
    ///    this correlation (dual queue);
    /// 5. `Converted` re-queues a `Return` spatial scheduler event
    ///    (`SchedulerEventKind::Return`) at `new_return_tick` on
    ///    `op.flight`'s `src` segment — no substrate effect at
    ///    return-tick;
    /// 6. update the render-registry flight status.
    pub fn cancel(&mut self, core: &Universe, op: CancelOp) {
        // 1. Clear demander pending_request reservation. Always run
        //    except for `OwnerKilledReturning` where cargo was
        //    already delivered before the kill. The wake fires ONLY
        //    when a pending request existed (conditional — pinned by
        //    the wake_traj oracle).
        if op.disposition != FlightDisposition::OwnerKilledReturning
            && let Some(seg_arc) = core.segment_arc(op.demander_segment)
        {
            let mut seg = seg_arc.lock().expect("segment lock poisoned");
            // Cross-owner: `pending_requests` is the scheduler-facing
            // spatial state on `SpatialSim.segment_spatial`;
            // `slot_banks` is
            // the core port endpoint on `Segment`. The two locks are
            // disjoint by construction; statement
            // order is remove → clear → wake. `BTreeMap::remove`
            // returns the entry by value so the spatial guard drops at
            // the end of the `let` before the port writes. Both touches
            // are sequential ⇒ no
            // contention / deadlock.
            let pending = self
                .segment_spatial
                .get(&op.demander_segment)
                .expect("segment_spatial entry missing for demander")
                .lock()
                .expect("spatial lock poisoned")
                .pending_requests_mut()
                .remove(&op.correlation);
            if let Some(pending) = pending {
                seg.port_state
                    .slot_banks_mut()
                    .slot_clear_incoming_reservation(
                        pending.station_id,
                        pending.slot_id,
                        pending.reserved_quantity,
                    );
                // `slot_clear_incoming_reservation`
                // mutates `SlotBank.reserved_incoming`, which is
                // exposed in `StationInfo.slots[].reserved_incoming` that
                // `StationCacheEntry` mirrors on the client. The client's
                // station cache sync is dirty-bitmap driven; without
                // this mark the cache stays stale until *some* unrelated
                // mutation dirties the segment. Symmetric to the
                // dirty-mark on the Dispatch/Return path
                // in `pre_core`'s due-effect drain.
                seg.mark_slot_banks_dirty_batch(&[pending.station_id]);
                // `is_awake` lives on
                // the spatial-owned `station_index`. The
                // earlier spatial guard above was
                // dropped at the end of its `let` binding (the
                // `pending_requests_mut().remove(...)` returns the
                // entry by value), so re-lock `segment_spatial` here
                // for the spatial wake. Locks acquired sequentially:
                // segment is already held, spatial is re-acquired and
                // released within this block — no nested-spatial
                // contention.
                self.segment_spatial
                    .get(&op.demander_segment)
                    .expect("segment_spatial entry missing for demander")
                    .lock()
                    .expect("spatial lock poisoned")
                    .station_index_mut()
                    .wake(pending.station_id);
            }
        }

        // 2. AgedOut never had a flight; nothing else to do.
        if op.disposition == FlightDisposition::AgedOut {
            return;
        }

        // 3. Determine which segments to sweep, from the
        //    **self-contained** op (no
        //    `active_flights` read). `op.flight` is the
        //    emission-composed flight ref (always `Some` for
        //    kill/convert; `None` only for `AgedOut`, which already
        //    returned at step 2 — so the `None` arm is unreachable
        //    here, kept as the defensive demander-only fallback).
        //    `op.flight.{src,dst}_segment` is composed at emission
        //    from the same immutable `FlightArrays` rows the render
        //    registry's `FlightInfo` was built from.
        let sweep_segments: Vec<SegmentId> = match op.flight {
            Some(f) if f.src_segment != f.dst_segment => vec![f.src_segment, f.dst_segment],
            Some(f) => vec![f.src_segment],
            None => vec![op.demander_segment],
        };

        // 4. Sweep the disposition's substrate AND spatial kinds for
        //    this correlation. The dual-queue
        //    model means cancel runs two parallel sweeps per segment —
        //    substrate via `seg.port_state_mut().sweep_effects` (the
        //    `{EnergyWithdraw, Withdraw, Deposit}` masks for any same-tick
        //    energy/cargo effects) and spatial via
        //    `spatial.sweep_scheduler_events` (the `{Dispatch, Return}`
        //    masks for the agent-side reservoir bookkeeping, which is
        //    spatial-only). Correlation-keyed sweeping is equivalent
        //    to a `(network_id, flight_id)` + kind filter (one flight
        //    ⇒ one correlation; see `CoreCorrelationId`).
        let masks = cancel_sweep_kinds(op.disposition, op.flight.map(|f| f.direction));
        // Capture the swept Return event (if any)
        // from `op.flight.src_segment`'s spatial sweep so step 5's
        // Converted re-queue can preserve the original
        // `station_generation` stamp. Reading the owner generation at
        // cancel-apply time would stamp NEW's gen if the owner had
        // already been removed-and-readded by then, defeating the
        // ABA gate.
        let mut original_return: Option<SchedulerApplyEvent> = None;
        for seg_id in &sweep_segments {
            // No-poison: a release-side underflow
            // is collected here and asserted AFTER the segment lock drops —
            // a `debug_assert!` panic under the lock would poison the `Mutex`.
            let mut outgoing_release_underflow = false;
            // Whether this segment's sweep released any supplier's outgoing
            // reservation (raising `available_to_supply`). Carried out of the
            // segment block below — where `released_suppliers` is scoped — to
            // the spatial re-lock, which arms the periodic capacity broadcast.
            let mut released_any = false;
            // Still-queued `PowerBufferDrain`s swept on this segment —
            // their server-only ledger entries drop after the segment
            // lock releases (queue-presence is the discriminator: a
            // fired drain is not in the queue and its entry retires via
            // the `pre_core` strictly-past sweep instead). Mirrors
            // no-op (empty ledger).
            let mut swept_drains: Vec<PowerBufferId> = Vec::new();
            if let Some(seg_arc) = core.segment_arc(*seg_id) {
                let mut seg = seg_arc.lock().expect("segment lock poisoned");
                // `sweep_effects` returns the swept entries so we can
                // undo per-kind bookkeeping for each unfired effect.
                // Queue-presence is the discriminator throughout: a
                // still-queued effect means apply hasn't fired yet;
                // fired entries are NOT in the queue (they were drained
                // by the wave-head due-effect drain).
                //
                // Station-slot ABA defense: gate each release on the
                // target station's liveness + generation match against
                // the stamp captured at enqueue. A mismatch means the
                // station was tombstoned (and possibly slot-reused)
                // between enqueue and cancel apply — NEW (if any) must
                // not be touched. `is_valid` + generation are both
                // required (a tombstoned-not-yet-reused slot keeps its
                // pre-tombstone generation, so the gen check alone
                // would falsely match).
                // Suppliers whose outgoing reservation we released
                // (for the cache dirty-mark), and the subset whose
                // `available_to_supply` went 0 → positive (for the
                // output-belt wake — see below).
                let mut released_suppliers: Vec<SlotBankId> = Vec::new();
                let mut belt_wake_slots: Vec<(SlotBankId, SlotId)> = Vec::new();
                let current_tick = {
                    let (port_state, _power, _, ctick) = seg.port_power_parts_mut();
                    let swept = port_state.sweep_effects(op.correlation, masks.substrate);
                    for ee in swept {
                        match ee.effect {
                            // A swept (unfired) `PowerBufferDrain`: no
                            // core state to undo (nothing was reserved
                            //), only the server-only ledger
                            // entry to drop so the commit gate stops
                            // double-counting the killed flight.
                            // Collected here, dropped after the lock
                            // (the ledger lives on `self`, not the
                            // segment).
                            CoreEffect::PowerBufferDrain { buffer, .. } => {
                                swept_drains.push(buffer);
                            }
                            // A swept (unfired) `PortWithdraw` means the
                            // drone never picked up the cargo (cancelled before
                            // its pickup tick — `dispatch_tick` for PUSH,
                            // `dst_arrival_tick` for PULL), so
                            // the items stay in the slot and the outgoing
                            // reservation must be released — pure release, no
                            // item removal. Queue-presence is the
                            // discriminator (same as energy): a FIRED Withdraw
                            // already cleared `reserved_outgoing` via
                            // `remove_items_with_reservation` and is not in the
                            // queue, so it is never swept ⇒ no double-release.
                            // `Withdraw` is in both the `OwnerKilledOutbound` and
                            // `Converted` substrate masks; both correctly release
                            // (a Converted flight returns cargo to source, so the
                            // supplier keeps its items). ABA gate: a reused
                            // slot is skipped so NEW's `reserved_outgoing` is
                            // untouched.
                            CoreEffect::PortWithdraw {
                                port: cp,
                                bank_generation: station_generation,
                                qty,
                                ..
                            } => {
                                let st = cp.port.bank;
                                if !port_state
                                    .slot_banks()
                                    .slot_bank_aba_ok(st, station_generation)
                                {
                                    continue;
                                }
                                let slot = cp.port.slot;
                                let avail_before = port_state
                                    .slot_banks()
                                    .slot_bank(st)
                                    .and_then(|s| s.available_to_supply(slot.idx()))
                                    .unwrap_or(0);
                                if port_state
                                    .slot_banks_mut()
                                    .slot_clear_outgoing_reservation(st, slot, qty)
                                {
                                    outgoing_release_underflow = true;
                                }
                                let avail_after = port_state
                                    .slot_banks()
                                    .slot_bank(st)
                                    .and_then(|s| s.available_to_supply(slot.idx()))
                                    .unwrap_or(0);
                                released_suppliers.push(st);
                                // Only when the release unblocks the
                                // output belt (0 → positive) — avoids spurious
                                // belt wakes / wake_traj churn.
                                if avail_before == 0 && avail_after > 0 {
                                    belt_wake_slots.push((st, slot));
                                }
                            }
                            _ => {}
                        }
                    }
                    ctick
                };
                // `reserved_outgoing` is client-visible via
                // `SlotInfo` (unlike `reserved_energy`), so the
                // release must dirty the supplier station's cache. Symmetric
                // to the demander-side `slot_clear_incoming_reservation` +
                // `mark_stations_dirty_batch` above.
                if !released_suppliers.is_empty() {
                    seg.mark_slot_banks_dirty_batch(&released_suppliers);
                    released_any = true;
                }
                // A release raises `available_to_supply` without a raw
                // `item_count` transition, so the normal `became_non_empty`
                // downstream wake never fires — a sleeping output belt would
                // miss the freed cargo. Wake it directly.
                for (st, slot) in belt_wake_slots {
                    seg.wake_supply_slot_output_belts(st, slot, current_tick);
                }
            }
            // Drop the swept drains' server-only ledger entries
            // (post-lock — the ledger lives on `self`). Mirror no-op.
            for buffer in swept_drains {
                self.power_ledger_remove(*seg_id, buffer, op.correlation);
            }
            // No-poison: the segment lock has now
            // dropped. A release-side underflow — clearing more
            // `reserved_outgoing` than was reserved — is a release-accounting
            // bug that would under-reserve the slot and risk
            // over-delivery. It was `saturating_sub`-clamped above (no
            // corruption); assert it here so the tripwire never poisons the
            // `Mutex` (the energy/incoming sibling releases keep the same
            // pre-existing in-method assert — tightening those is a separate
            // sweep).
            debug_assert!(
                !outgoing_release_underflow,
                "cancel released more reserved_outgoing than reserved on \
                 segment {seg_id:?} (correlation {:?})",
                op.correlation
            );
            if let Some(spatial_mut) = self.segment_spatial.get(seg_id) {
                let mut sp = spatial_mut.lock().expect("spatial lock poisoned");
                // If this segment's sweep freed a supplier reservation, arm
                // its periodic capacity broadcast to fire at this tick's
                // `post_core`. The periodic already runs post-wave and
                // post-Dispatch — the correct read point for the freed
                // capacity — so the early fire re-advertises it ~1 tick after
                // the cancel instead of at the next scheduled periodic.
                if released_any {
                    sp.drone_queues_mut().arm_broadcast_countdown();
                }
                let swept_spatial = sp.sweep_scheduler_events(op.correlation, masks.spatial);
                // Capture the original Return event from
                // `op.flight.src_segment` for the Converted re-queue
                // below. Only the owner segment can contain a Return
                // event for this correlation (Return is on the owner
                // segment per the FlightInfo contract).
                if let Some(f) = op.flight
                    && *seg_id == f.src_segment
                {
                    original_return = swept_spatial
                        .into_iter()
                        .find(|e| matches!(e.kind, SchedulerEventKind::Return { .. }));
                }
            }
        }

        // 5. Re-queue Return event for Converted at the new tick, from
        //    the self-contained `op.flight` (no `active_flights`
        //    read). Return is
        //    a spatial-only event (no substrate side).
        //    Re-queue the original swept Return
        //    event VERBATIM at `new_return_tick`, preserving its
        //    original `station_generation` stamp. Re-composing via
        //    `return_scheduler_event` at this point would require
        //    reading the owner's current generation — which could be
        //    NEW's if the owner was already removed-and-readded since
        //    flight commit. The original swept stamp ensures the
        //    re-queued Return correctly skips at apply time if the
        //    owner has rotated.
        if let FlightDisposition::Converted { new_return_tick } = op.disposition
            && let Some(f) = op.flight
            && let Some(spatial_mut) = self.segment_spatial.get(&f.src_segment)
        {
            if let Some(swept_return) = original_return {
                let mut sp = spatial_mut.lock().expect("spatial lock poisoned");
                sp.enqueue_scheduler_event(new_return_tick, swept_return);
            } else {
                // Converted with no swept Return — sweep mask must
                // include Return for Converted (per cancel_sweep_kinds);
                // the only way to land here unexpectedly is a missing
                // original Return in the queue (already drained at the
                // cancel tick? cleanup bug?). Loud-fail under
                // sanity-check; release builds silently skip the
                // re-queue (a missing
                // flight produces no Return re-queue).
                //
                // Gated on `!op.target_never_enqueued` — a
                // cancel flagged at composition as targeting a
                // never-enqueued flight (the target sat in
                // `pending_outputs` and was suppressed by the enqueue
                // pre-pass) legitimately sweeps nothing; an empty sweep
                // is the EXPECTED case there, not a missing-Return bug.
                // The gate keeps catching real missing-Return bugs for
                // ordinary (enqueued-target) cancels.
                debug_assert!(
                    op.target_never_enqueued,
                    "Converted cancel for correlation={:?} on src_station={:?} found no \
                     swept Return event in the spatial sweep — the Return was either \
                     drained ahead of the cancel apply, or never enqueued.",
                    op.correlation, f.src_station,
                );
            }
        }

        // 6. Update render-registry status.
        let new_status = match op.disposition {
            FlightDisposition::OwnerKilledOutbound => FlightStatus::Cancelled,
            FlightDisposition::OwnerKilledReturning => FlightStatus::DeliveryComplete,
            FlightDisposition::Converted { new_return_tick } => {
                FlightStatus::ConvertedReturning { new_return_tick }
            }
            FlightDisposition::AgedOut => return,
        };
        self.update_flight_status(op.correlation, new_status);
    }

    /// Cleans up the named drone network's references to a removed
    /// station. Called from `consume_structural` for every
    /// station the segment-mutation pipeline tombstoned that was
    /// participating in a drone network — see
    /// [`crate::network::DroneNetwork::cleanup_for_removed_station`]
    /// for the contract.
    ///
    /// Stamps the cleanup's [`CancelOp`] entries onto
    /// [`Self::pending_drone_demand_expirations`] so the next
    /// `tick` merges them into `NetworkOutputs.demand_expirations`
    /// alongside the scheduler's age-based expiries. From there
    /// [`Self::enqueue_outputs`] queues each into
    /// `pending_demand_expired_applies` (via `queue_cancel`) keyed by
    /// `expired.apply_at_tick`, and the wire-emit phase ships per-client
    /// copies via the per-flight broadcast filter for the client's
    /// symmetric cleanup. The shared apply path
    /// (`apply_due_demand_expirations` →  `cancel`)
    /// releases the slot reservation on both sides.
    ///
    /// Silently no-ops if `network_id` is unknown (the station's
    /// network was removed in the same mutation, or the id is stale).
    pub(crate) fn cleanup_drone_network_for_removed_station(
        &mut self,
        core: &Universe,
        network_id: DroneNetworkId,
        removed: SlotBankRef,
    ) {
        let drone_pipeline_delay = self.drone_pipeline_delay;
        let current_tick = core.current_tick();
        let (mut demand_expirations, mut carry_home) =
            if let Some(arc) = self.drone_networks.get(network_id) {
                let mut net = arc.lock().expect("drone network lock poisoned");
                net.cleanup_for_removed_station(removed, current_tick, drone_pipeline_delay)
            } else {
                // The station's network was removed while its flights were still
                // airborne (`remove_drone_network` leaves in-flight flights to
                // complete via their pre-enqueued segment events). Removing an
                // endpoint STATION now still needs the flight cleanup: a silent
                // return here would leave the removed endpoint's queued paired
                // effects unswept — a withdraw that ABA-skips at the tombstoned
                // bank while its paired deposit fires at the surviving endpoint
                // fabricates cargo. The network's flight rows are gone, so
                // compose the same kill/convert cancels from the retained
                // correlation-keyed `active_flights` rows instead.
                self.compose_cleanup_from_flight_registry(
                    FlightRegistryScope::Network(network_id),
                    removed,
                    current_tick,
                    drone_pipeline_delay,
                )
            };
        // Station-removal hardening: a `SetStationNetwork` re-home is the
        // first state where a station's straddling flights live in a
        // network OTHER than its current one. The primary walk above reads
        // only the current `network_id` (via `cleanup_for_removed_station`
        // on the live network, or the gone-network fallback for that same
        // id), so an old-network flight the removed station still owns
        // would get no disposition cancel — a pre-pickup PUSH's paired
        // deposit then fires at the surviving endpoint with no debit at the
        // tombstoned bank: cargo fabrication. Compose the complement from
        // `active_flights` (flights in every OTHER network), disjoint from
        // the primary walk (`f.network_id != network_id` vs `== network_id`)
        // so no correlation is double-cancelled. The results merge into the
        // same `demand_expirations` / `carry_home` the carry-home compose +
        // drop-notify + `target_never_enqueued` funnel below process, so the
        // full disposition matrix is reproduced for the straddling flights.
        {
            let (extra_cancels, extra_carry_home) = self.compose_cleanup_from_flight_registry(
                FlightRegistryScope::AllExcept(network_id),
                removed,
                current_tick,
                drone_pipeline_delay,
            );
            demand_expirations.extend(extra_cancels);
            carry_home.extend(extra_carry_home);
        }
        // Carry-home (server-only): for each `Converted` PUSH
        // flight whose cargo is ABOARD, return the cargo to the
        // owner/supplier slot it came from. We **compose** the redirect HERE
        // (the cargo-aboard gate + the owner-generation ABA stamp must read
        // live state at the removal) but only **stage** it in
        // `pending_carry_home` — the local enqueue + broadcast happen in
        // `react_to_deposit_bounces` (post_core), in the final
        // correlation-sorted order, so the carry-home occupies the exact
        // lockstep position of a retype redirect (post-flights, sorted)
        // on both peers. Server-gated (`!is_client_mirror`): the mirror
        // enqueues the broadcast `BouncedRedeposit` op at wire-ingest.
        //
        // Because the enqueue is deferred to post_core, a *supplier* removal in
        // the same between-tick window will not yet find the redirect as a
        // pending owner-targeted deposit in the effect queue — so the drop
        // notify below also consults `pending_carry_home` (and consumes the
        // matching staged entry so react does not later broadcast an
        // unrecoverable redirect).
        if !self.is_client_mirror {
            for cand in carry_home {
                if let Some(op) = self.compose_carry_home(core, current_tick, &cand) {
                    self.pending_carry_home.push(op);
                }
            }
            // Removal-cleanup drop notification (server-only).
            // An owner-gone flight loses its ABOARD cargo: A (OwnerKilledOutbound
            // PUSH — the delivery deposit is cancel-swept before it fires), C
            // (PULL home delivery ABA-skips at the removed demander), G (a PUSH
            // carry-home / retype redirect ABA-skips at the removed
            // supplier). The observational `CargoDropped` is emitted iff the
            // cargo was GENUINELY aboard — i.e. the withdraw fired **and
            // debited**. That is observable HERE (but not at the later cancel
            // apply, where a fired-and-ABA-skipped withdraw is indistinguishable
            // from a fired-and-debited one) as "no pending withdraw on the
            // SUPPLIER segment": a withdraw still pending on a REMOVED PUSH
            // supplier fires later and ABA-skips (no debit), and a re-typed
            // supplier's withdraw bounces (no debit) — neither is aboard, so
            // neither is notified ("no pickup → no-op"). A same-window staged
            // carry-home for the removed owner is CONSUMED either way (react
            // must not broadcast a doomed redirect); it is notified only when
            // aboard. E (a normal PUSH return, no redirect) and D (empty
            // outbound) find no lost deposit / are not aboard ⇒ no emit.
            for op in &demand_expirations {
                let Some(fref) = op.flight else {
                    continue; // AgedOut — no flight, no cargo
                };
                // Consume any staged carry-home for this flight targeting the
                // removed owner (a supplier removal dooms the redirect).
                let staged_idx = self.pending_carry_home.iter().position(|r| {
                    r.correlation == op.correlation
                        && r.origin_seg == removed.segment
                        && r.station == removed.local
                });
                let staged = staged_idx.map(|idx| self.pending_carry_home.remove(idx));
                // Aboard = the withdraw fires-AND-debits. It lives on the flight's
                // supplier segment (PUSH `src` = the removed owner; PULL `dst` =
                // the alive far supplier). Direction-keyed because the two have
                // OPPOSITE outcomes for a still-pending withdraw:
                //  * already fired (`None`) ⇒ debited (its supplier was alive
                //    when it fired) ⇒ aboard, either direction.
                //  * PUSH pending ⇒ the withdraw fires later on the *removed*
                //    owner ⇒ ABA-skips (no debit) ⇒ NOT aboard.
                //  * PULL pending ⇒ the alive far supplier debits it, so it is
                //    aboard iff it fires before the cancel sweeps it — the same
                //    `< apply_at_tick` prediction as the carry-home gate (the
                //    D-loss boundary: PULL owner removed at the far-pickup tick).
                let supplier_seg = match fref.direction {
                    FlightDirection::Push => fref.src_segment,
                    FlightDirection::Pull => fref.dst_segment,
                };
                let withdraw_tick = core.segment_arc(supplier_seg).and_then(|arc| {
                    arc.lock()
                        .expect("segment lock poisoned")
                        .port_state()
                        .pending_effect_tick(op.correlation, &[EffectKind::Withdraw])
                });
                let aboard = match withdraw_tick {
                    None => true,
                    Some(w) => {
                        matches!(fref.direction, FlightDirection::Pull)
                            && factory_types::tick_is_after(op.apply_at_tick, w)
                    }
                };
                if !aboard {
                    continue; // pre-pickup / ABA-skip / swept-before-fire ⇒ nothing aboard
                }
                // The lost deposit's `(item, qty)` (also excludes a
                // never-enqueued flight — no deposit ⇒ no emit).
                let dropped = match op.disposition {
                    FlightDisposition::OwnerKilledOutbound => {
                        // A: the delivery deposit at the (alive) demander, which
                        // the cancel will sweep. Its station id isn't carried by
                        // the cancel lane, so read by correlation.
                        core.segment_arc(op.demander_segment).and_then(|arc| {
                            arc.lock()
                                .expect("segment lock poisoned")
                                .port_state()
                                .peek_deposit_qty(op.correlation)
                        })
                    }
                    FlightDisposition::OwnerKilledReturning => {
                        // C/G: the deposit targeting the removed owner (ABA-skips
                        // there), or a same-window staged carry-home.
                        core.segment_arc(removed.segment)
                            .and_then(|arc| {
                                arc.lock()
                                    .expect("segment lock poisoned")
                                    .port_state()
                                    .peek_deposit_to_slot_bank(op.correlation, removed.local)
                            })
                            .or_else(|| staged.map(|r| (r.item, r.qty)))
                    }
                    _ => None, // Converted (recovered / no-op), AgedOut
                };
                if let Some((item, qty)) = dropped
                    && let Some(world) = core.world_for_segment(removed.segment)
                {
                    self.pending_cargo_dropped.push(CargoDropped {
                        correlation: op.correlation,
                        world,
                        station: removed,
                        item,
                        qty,
                    });
                }
            }
        }
        // Stamp `target_never_enqueued` here —
        // the single funnel every production cleanup path buffers
        // through (per-commit `consume_structural`, the `RemoveWorld`
        // cascade, the wholesale removed-segment cleanup). The
        // `DroneNetwork` composer cannot see the driver's
        // `pending_outputs`; this membership check is what flags a
        // cancel whose target flight was DECIDED last tick but not yet
        // enqueued, so the enqueue pre-pass suppresses the pair in the
        // same merged batch and the `Converted` missing-Return assert
        // tolerates the empty sweep. Always `false` on mirrors
        // (`pending_outputs` is never set there).
        self.pending_drone_demand_expirations
            .extend(demand_expirations.into_iter().map(|mut op| {
                op.target_never_enqueued = self
                    .pending_outputs
                    .as_ref()
                    .is_some_and(|o| o.flights.iter().any(|f| f.request_id == op.correlation));
                op
            }));
    }

    /// Network-object-less sibling of
    /// [`DroneNetwork::cleanup_for_removed_station`]: composes the removed
    /// station's kill/convert cancels (+ PUSH carry-home candidates) from
    /// the retained correlation-keyed `active_flights` rows. Two callers,
    /// selected by `scope`:
    ///
    /// * [`FlightRegistryScope::Network`] — the station's current network
    ///   was already removed while its flights were still airborne (the
    ///   network-alive walk in [`Self::cleanup_drone_network_for_removed_station`]
    ///   found no live network object).
    /// * [`FlightRegistryScope::AllExcept`] — the **station-removal
    ///   hardening complement sweep**: straddling flights in networks
    ///   *other* than the station's current one, created by a prior
    ///   `SetStationNetwork` re-home. The current-network walk reads only
    ///   the current network's flights, so without this an old-network
    ///   flight the removed station owns gets no disposition cancel and
    ///   its paired deposit fabricates cargo at the surviving endpoint.
    ///   The two scopes partition `active_flights` by `f.network_id`
    ///   against the current network, so they never double-cancel a
    ///   correlation.
    ///
    /// Each peer composes from the rows it holds — the same per-peer
    /// posture as the network-alive path, whose flight set is
    /// subscription-filtered on mirrors too; iteration is
    /// correlation-ordered (BTreeMap), so emission order is deterministic.
    ///
    /// Terminal rows (`Cancelled` / `DeliveryComplete`) are skipped —
    /// their cancels already ran. Leg classification is by the
    /// wire-carried tick schedule (the same timeline the flight layer's
    /// own transitions run on); the exact-arrival-tick boundary is
    /// conservation-safe either way, because the cancel applies
    /// `drone_pipeline_delay` later and sweeps by correlation — a deposit
    /// that fired in the window simply leaves nothing to sweep, and the
    /// aboard test in the drop-notify reads the actual pending effects.
    ///
    /// **Compose-only** (the hardening's documented best-effort edge): the
    /// complement sweep reads `active_flights` but does not mutate the
    /// stale network's live flight rows, so a *second* straddling removal
    /// of the same flight's other endpoint can re-classify and re-emit a
    /// cancel for a correlation already swept. Deterministic on both peers
    /// and conservation-safe (the later cancel finds nothing to sweep) —
    /// the same best-effort class as the drone-cargo-resilience
    /// double-reconfiguration caveats.
    fn compose_cleanup_from_flight_registry(
        &self,
        scope: FlightRegistryScope,
        removed: SlotBankRef,
        current_tick: Ticks,
        drone_pipeline_delay: Ticks,
    ) -> (Vec<CancelOp>, Vec<CarryHomeRedeposit>) {
        let apply_at_tick = current_tick.wrapping_add(drone_pipeline_delay);
        let mut cancels = Vec::new();
        let mut carry_home = Vec::new();
        for entry in self.active_flights.values() {
            let f = &entry.flight;
            if !scope.includes(f.network_id) || (f.src != removed && f.dst != removed) {
                continue;
            }
            let (returning, new_return_tick) = match entry.status {
                FlightStatus::Cancelled | FlightStatus::DeliveryComplete => continue,
                FlightStatus::ConvertedReturning { new_return_tick } => (true, new_return_tick),
                FlightStatus::Active => (
                    !factory_types::tick_is_after(f.dst_arrival_tick, current_tick),
                    // A conversion's return leg spans one one-way home leg
                    // from now — the same duration the original schedule's
                    // return leg spans. Only read by the conversion arm.
                    current_tick.wrapping_add(f.return_tick.wrapping_sub(f.dst_arrival_tick)),
                ),
            };
            let disposition = if f.src == removed {
                // Owner removed: kill (the drone has no home to return to).
                if returning {
                    FlightDisposition::OwnerKilledReturning
                } else {
                    FlightDisposition::OwnerKilledOutbound
                }
            } else if !returning {
                // Far endpoint removed mid-Outbound: convert home. A PUSH
                // conversion's cargo rides home — capture the owner-slot
                // identity for the carry-home composer.
                if f.direction == FlightDirection::Push {
                    carry_home.push(CarryHomeRedeposit {
                        correlation: f.request_id,
                        origin_seg: f.src.segment,
                        station: f.src.local,
                        slot: f.src_slot,
                        item: f.item_type,
                        qty: f.quantity,
                        demander_segment: f.dst.segment,
                        new_return_tick,
                    });
                }
                FlightDisposition::Converted { new_return_tick }
            } else {
                // Far endpoint removed while Returning: the drone is
                // already heading home to the (alive) owner — nothing to
                // cancel.
                continue;
            };
            let demander_segment = match f.direction {
                FlightDirection::Push => f.dst.segment,
                FlightDirection::Pull => f.src.segment,
            };
            cancels.push(CancelOp {
                correlation: f.request_id,
                // Per-flight: equals the `scope`'s id in the `Network`
                // case, and is each straddling flight's own (possibly
                // stale) network in the `AllExcept` complement sweep.
                network_id: f.network_id,
                flight_id: f.flight_id,
                demander_segment,
                disposition,
                apply_at_tick,
                flight: Some(CancelFlightRef {
                    src_segment: f.src.segment,
                    dst_segment: f.dst.segment,
                    src_station: f.src.local,
                    transport_mode: f.transport_mode,
                    direction: f.direction,
                }),
                // Stamped at the shared buffering funnel, like every
                // cleanup-composed cancel.
                target_never_enqueued: false,
            });
        }
        (cancels, carry_home)
    }

    /// Drives the generic [`StructuralEvent`] seam. For each
    /// [`StructuralEvent::PortRemoved`] a segment mutation's
    /// `RemovalOp::Station` recorded (before the slot was tombstoned),
    /// perform — in this exact order — the demander-side
    /// `pending_requests` clear then the universe-level
    /// [`Self::cleanup_drone_network_for_removed_station`].
    ///
    /// The `network_id` is joined here from the
    /// spatial-owned `SegmentStationSpatialIndex` (whose `on_removed`
    /// is a no-op, so the column-mirror leaves the stale-but-correct
    /// value at the just-tombstoned `station_index[idx]`). Called per
    /// drained entry from the tail of
    /// [`Self::commit_segment_batch_paired`] — per-commit (not at
    /// tick start) so the join happens
    /// before any subsequent commit can reuse the slot.
    ///
    /// The cascade path
    /// ([`Self::cascade_drone_state_for_removed_world`]) does **not**
    /// route here — it performs no demander clear today and joins
    /// `network_id` from `station_index` directly.
    ///
    /// Non-`PortRemoved` events (`PortAdded` / `PortConfigChanged`,
    /// the substrate vocabulary future-proofing) are a no-op for this
    /// entry.
    fn consume_structural(&mut self, core: &Universe, event: StructuralEvent) {
        let StructuralEvent::PortRemoved(port) = event else {
            return;
        };
        let station_id = port.port.bank;
        let station_ref = SlotBankRef {
            segment: port.segment,
            local: station_id,
        };
        // Spatial guard scope — demander-side `pending_requests`
        // clear FIRST (wakeless `BTreeMap::retain` on the
        // scheduler-facing `pending_requests`, trivially disjoint
        // from the station tombstone; strictly precedes the
        // cleanup-emit below so a later `DemandExpired` apply finds
        // the ledger empty — the expiry-suppression invariant),
        // then read the `network_id` from the column-mirror inside
        // the same guard. The guard drops at the end of this block,
        // before `cleanup_drone_network_for_removed_station` takes
        // `&mut self`. No `SpatialSim::commit_segment_batch_paired`
        // bare-API path can populate `station_index` without a
        // paired commit (the bare-commit station-op assertion
        // forbids it); for the cascade-less paired-callers' contract
        // a missing entry can only mean an out-of-bounds station_id
        // or a malformed test setup — fall through to
        // `DroneNetworkId::NONE` (the inert placeholder is filtered
        // out by `cleanup_drone_network_for_removed_station`'s
        // `drone_networks.get(network_id)` lookup miss; the only-Some
        // path inside that fn is the cleanup, so a NONE id silently
        // no-ops). **Doc precision:** the
        // present-spatial path reads `station_index.network_id(sid)`,
        // which for an out-of-range / tombstoned `sid` returns
        // `DroneNetworkId::default()` (= `DroneNetworkId(0)`), NOT
        // `NONE`. That's still safe in practice because
        // `cleanup_drone_network_for_removed_station`'s subsequent
        // retain-by-station-ref filter is a no-op for non-member
        // stations — but the safety hinges on the *consumer*
        // tolerating spurious calls, not on a NONE sentinel. Only
        // the `else` arm here returns NONE.
        let network_id = if let Some(spatial) = self.segment_spatial.get(&port.segment) {
            let mut s = spatial.lock().expect("spatial lock poisoned");
            s.pending_requests_mut()
                .retain(|_, pending| pending.station_id != station_id);
            // Scrub parked demand requests for the removed
            // demander from this segment's queues. Removal clears the
            // `pending_requests` ledger + supplier advertisements but not
            // the demand buffers; a demand produced before removal would
            // otherwise be ingested once the demander's (possibly deferred)
            // network exists and matched on a stale / `SlotBankId`-reused
            // coord-registry entry. Network-independent — fires even when
            // the network is absent at removal (the hole's precondition).
            s.drone_queues_mut()
                .scrub_demand_requests_for_station(station_ref);
            let nid = s.station_index().network_id(station_id);
            // Clear the removed station's spatial network
            // membership so the network-create backfill (which filters by
            // `network_id == N`) cannot resurrect this dead `StationRef`
            // into a registry — the registry drop below only reaches it if
            // its network already exists, but a station removed before its
            // (deferred) network is created has no network to drop from.
            s.station_index_mut().clear_network_membership(station_id);
            nid
        } else {
            DroneNetworkId::NONE
        };
        // Network-side cleanup — `&mut self`, cannot hold the
        // spatial guard. Segment-then-spatial lock order preserved
        // (no segment lock involved; spatial guard already dropped).
        self.cleanup_drone_network_for_removed_station(core, network_id, station_ref);
        // Station-removal scrub of the two surfaces
        // `cleanup_for_removed_station` leaves stale — the universe-wide
        // replicated demand-gen caches and the surviving supplier
        // segment's parked carriers (both pre-existing gaps). Per
        // `PortRemoved`; removals are rare user ops so the per-station
        // walk is fine.
        self.scrub_supplier_station_advertisements(station_ref);
        // Record the eviction for the per-client wire channel so a
        // client that does NOT hold this supplier's world drops the
        // carrier-fed phantom: it never applies the structural removal, so its
        // own `consume_structural` never fires and the phantom would otherwise
        // strand in its per-segment supplier sub-cache. Server only — a client
        // mirror evicts via this same scrub locally (held removal) or via the
        // wire channel (unheld), and never emits carriers itself.
        if !self.is_client_mirror {
            self.last_supplier_evictions.push(station_ref);
        }
        // Drop any supplier reconfiguration locks on the removed
        // station (all slots, all handles). With no live-generation check on
        // the lock store, station removal IS the ABA defense: a
        // reused slot index cannot inherit a removed station's lock.
        self.reconfig_locks
            .retain(|(s, _slot, _handle), _| *s != station_ref);
    }

    /// Snapshots `(StationRef, DroneNetworkId)` for every live station on
    /// `seg_id`, reading the core station arrays and the paired spatial
    /// `station_index` under the segment-then-spatial lock order. Purely
    /// read-only — it mutates nothing — so callers may collect across many
    /// segments before invoking the `&mut self`
    /// [`Self::cleanup_drone_network_for_removed_station`] per pair (the
    /// collect-all-then-clean shape both callers rely on for byte-identity).
    ///
    /// Returns an empty `Vec` if `seg_id` has no live core segment. For a live
    /// segment, every alive station is collected; its network id comes from the
    /// paired `SegmentSpatialState`'s `station_index`. A station-bearing
    /// segment always has a `segment_spatial` entry (the paired commit API that
    /// adds stations requires it); were one somehow missing, the stations are
    /// still collected, each with a default (`DroneNetworkId::default()`) id —
    /// which [`Self::cleanup_drone_network_for_removed_station`]'s
    /// `drone_networks.get(network_id)` lookup treats as a no-op miss.
    ///
    /// Shared by [`Self::cascade_drone_state_for_removed_world`] (per-world)
    /// and [`Self::cleanup_drone_state_for_removed_segment`]
    /// (per-segment).
    fn collect_segment_stations_to_clean(
        &self,
        core: &Universe,
        seg_id: SegmentId,
    ) -> Vec<(SlotBankRef, DroneNetworkId)> {
        let mut to_clean: Vec<(SlotBankRef, DroneNetworkId)> = Vec::new();
        let Some(segment_arc) = core.segment_arc(seg_id) else {
            return to_clean;
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        let stations = segment.port_state().slot_banks();
        use factory_core::utils::soa_lifecycle::TombstonedArrays;
        // `network_id` lives on the
        // spatial-owned `station_index`. Lock the paired `SegmentSpatialState`
        // (segment-then-spatial order).
        let spatial_guard = self
            .segment_spatial
            .get(&seg_id)
            .map(|m| m.lock().expect("spatial lock poisoned"));
        for idx in stations.is_alive().iter_set_bits() {
            let sid = SlotBankId::new(idx as u16);
            let Some(station_ref) = stations.global_id(sid) else {
                continue;
            };
            let network_id = spatial_guard
                .as_ref()
                .map(|s| s.station_index().network_id(sid))
                .unwrap_or_default();
            to_clean.push((station_ref, network_id));
        }
        to_clean
    }

    /// Cleans the drone-network state — supplier cache, pending demands, and
    /// in-flight trips — for every live station on `segment`, mirroring the
    /// per-station removal seam (`consume_structural` →
    /// [`crate::network::DroneNetwork::cleanup_for_removed_station`]). Used by
    /// the wholesale segment-removal entry points, which (unlike per-station
    /// removal) otherwise bypass that seam and leak the segment's stations'
    /// network state.
    ///
    /// MUST run BEFORE the core segment is removed and BEFORE its
    /// `segment_spatial` entry is dropped — the collection reads both.
    ///
    /// The flight kills and [`CancelOp`] emission are server-authoritative: a
    /// mirror's flight registry converges through the server's per-flight
    /// cancel wire path instead, and a mirror must NOT locally emit
    /// [`CancelOp`]s — they are never broadcast (so they would diverge from
    /// the server's authoritative per-flight cancellation fan-out) and must
    /// not sit in `pending_drone_demand_expirations` across a snapshot (the
    /// snapshot path asserts that buffer empty). A client mirror therefore
    /// takes only the bookkeeping half: the demander/supplier-keyed
    /// drone-network scrub ([`DroneNetwork::scrub_for_removed_segments`]),
    /// which would otherwise leave dangling entries until a full resync. This
    /// is the same mirror/server split the `UniverseOp::RemoveWorld` apply
    /// path makes around [`Self::cascade_drone_state_for_removed_world`]; the
    /// mode branch lives inside this method because both wholesale
    /// segment-removal callers ([`Self::remove_segment`] and the
    /// embedder-owner path through `factory_client`'s
    /// `ClientWorldMut::remove_segment`) funnel here.
    pub fn cleanup_drone_state_for_removed_segment(&mut self, core: &Universe, segment: SegmentId) {
        let removed: BTreeSet<SegmentId> = std::iter::once(segment).collect();
        if self.is_client_mirror() {
            self.scrub_drone_networks_for_removed_segments(&removed);
        } else {
            let to_clean = self.collect_segment_stations_to_clean(core, segment);
            for (station_ref, network_id) in to_clean {
                self.cleanup_drone_network_for_removed_station(core, network_id, station_ref);
            }
        }
        // The network-cache cleanup above (per-station cascade on
        // the server, wholesale scrub on the mirror) leaves the
        // surviving segments' replicated demand-gen caches stale — scrub
        // the removed segment's suppliers from them. The removed
        // segment's own cache + carriers are excluded from the walk
        // (`scrub_segment_caches_for_removed_segments` skips `removed`):
        // they die with its `segment_spatial` entry, dropped either by
        // the caller (`Self::remove_segment`) or by the next tick-start
        // `reconcile_segment_spatial` (the `ClientWorldMut::remove_segment`
        // path leaves the core segment removed but the spatial entry to
        // the reconcile).
        self.scrub_segment_caches_for_removed_segments(&removed);
    }

    /// Locks every drone network in slot order and drops the
    /// scheduler-facing bookkeeping referencing the `removed` segments
    /// ([`DroneNetwork::scrub_for_removed_segments`]). Returns the
    /// total dropped-entry count. Callers hold the between-tick
    /// ingress contract (no scheduler job in flight — the worker owns
    /// `DroneNetwork` state while one is).
    fn scrub_drone_networks_for_removed_segments(
        &mut self,
        removed: &BTreeSet<SegmentId>,
    ) -> usize {
        let mut dropped = 0;
        for (_, arc) in self.drone_networks.iter() {
            let mut network = arc.lock().expect("drone network lock poisoned");
            dropped += network.scrub_for_removed_segments(removed);
        }
        dropped
    }

    /// Walks every per-segment demand-gen supplier cache and applies
    /// `f`, locking each spatial sibling in `BTreeMap` slot order and
    /// skipping the `excluded` segments (whose caches are about to be
    /// dropped). The per-segment caches are the universe-wide replicated
    /// demand-gen view (`has_potential_supplier`), so a removed or
    /// re-keyed supplier must be scrubbed from all of them, not just the
    /// network caches. Mutates only through the spatial `Mutex`es —
    /// callers must hold no `segment_spatial` guard.
    fn for_each_segment_supplier_cache(
        &self,
        excluded: &BTreeSet<SegmentId>,
        mut f: impl FnMut(&mut SupplierCache),
    ) {
        for (seg_id, m) in self.segment_spatial.iter() {
            if excluded.contains(seg_id) {
                continue;
            }
            let mut spatial = m.lock().expect("spatial lock poisoned");
            // The per-segment cache is partitioned by network — apply
            // the scrub to each network's sub-cache. A removed/re-keyed
            // supplier slot lives in exactly one sub-cache (its network's), so
            // this scrubs it wherever it is; memberless sub-caches are pruned
            // by the next scatter.
            for cache in spatial
                .drone_queues_mut()
                .supplier_caches_mut()
                .values_mut()
            {
                f(cache);
            }
        }
    }

    /// Config-change scrub for one reconfigured supply slot: drops
    /// the slot's now-stale advertisement from all three invalidation
    /// surfaces — every drone-network scheduler cache, every per-segment
    /// demand-gen cache, and the committed segment's capacity carriers.
    /// The slot re-advertises under its new config at the next periodic
    /// broadcast (≤ `CAPACITY_BROADCAST_INTERVAL` ticks). `station.segment`
    /// IS the committed segment (the reconfigured station lives there),
    /// so its carriers are the only ones that can hold a parked update
    /// for this supplier (all three producers push to the supplier's own
    /// segment queues).
    fn scrub_supplier_slot_advertisements(&mut self, station: SlotBankRef, slot: SlotId) {
        for (_, arc) in self.drone_networks.iter() {
            let mut network = arc.lock().expect("drone network lock poisoned");
            network.drop_supplier_slot(station, slot);
        }
        self.for_each_segment_supplier_cache(&BTreeSet::new(), |cache| {
            cache.drop_supplier_slot_entries(station, slot);
        });
        if let Some(m) = self.segment_spatial.get(&station.segment) {
            let mut spatial = m.lock().expect("spatial lock poisoned");
            spatial
                .drone_queues_mut()
                .scrub_capacity_carriers_for_slot(station, slot);
        }
    }

    /// Station-removal scrub for a removed supplier whose segment
    /// survives (the per-`PortRemoved` funnel [`Self::consume_structural`]).
    /// The network-cache half is already done by
    /// [`crate::network::DroneNetwork::cleanup_for_removed_station`]; this
    /// closes the two pre-existing gaps it leaves — the universe-wide
    /// per-segment demand-gen caches (which would otherwise match the
    /// ghost supplier forever via `has_potential_supplier`) and the
    /// removed station's surviving-segment carriers (a parked update
    /// would otherwise re-insert the ghost into the network cache one
    /// tick after the network scrub).
    fn scrub_supplier_station_advertisements(&mut self, station: SlotBankRef) {
        self.for_each_segment_supplier_cache(&BTreeSet::new(), |cache| {
            cache.drop_supplier_entries(station);
        });
        if let Some(m) = self.segment_spatial.get(&station.segment) {
            let mut spatial = m.lock().expect("spatial lock poisoned");
            spatial
                .drone_queues_mut()
                .scrub_capacity_carriers_for_station(station);
        }
    }

    /// Wholesale-removal scrub: drops every supplier living on a
    /// `removed` segment from the **surviving** segments' per-segment
    /// demand-gen caches. The removed segments' own caches and carriers
    /// die with them (`segment_spatial.remove`), and a surviving
    /// segment's carriers only ever hold its own suppliers, so only the
    /// replicated demand-gen caches need this scrub. The network-cache
    /// half is the per-station cascade (server) /
    /// [`Self::scrub_drone_networks_for_removed_segments`] (mirror); this
    /// is the per-segment-cache half both leave open. Called from both
    /// branches of [`Self::cleanup_drone_state_for_removed_segment`] and
    /// from [`Self::remove_world_cache`].
    fn scrub_segment_caches_for_removed_segments(&mut self, removed: &BTreeSet<SegmentId>) {
        self.for_each_segment_supplier_cache(removed, |cache| {
            cache.scrub_for_removed_segments(removed);
        });
    }

    /// Drives the station-removal cascade for every station
    /// in every segment of `world_id`. For each alive station, this
    /// calls the private `cleanup_drone_network_for_removed_station`
    /// helper which drops the station's pending demands / dispatches /
    /// supplier-cache entries from its drone network and emits
    /// [`DemandExpired`] events for in-flight flights touching the
    /// station (`OwnerKilledOutbound` / `OwnerKilledReturning` /
    /// `Converted`, per the disposition contract in `flight.rs`).
    ///
    /// All emitted entries flow into
    /// `pending_drone_demand_expirations` for the normal `tick`-side
    /// drain / broadcast / apply pipeline — including entries whose
    /// `demander_segment` is in the world being removed. Those
    /// intra-world entries become graceful no-ops on apply because
    /// `cancel` (and the wire bucketing layer) gate
    /// segment access through `segment_arc(...)?` / `world_for_segment`
    /// lookups that miss for dropped segments. Cross-world entries —
    /// the load-bearing case where the cascade's caller must NOT
    /// suppress — reach the surviving endpoint's world through the
    /// per-flight broadcast filter and apply normally.
    ///
    /// No-ops if `world_id` is unknown. Used by the
    /// `UniverseOp::RemoveWorld` apply path on the **server only**:
    /// `factory_protocol::mutation::apply_universe_op` gates this
    /// call with `if !spatial.is_client_mirror()` — the drone
    /// subsystem is server-authoritative. Client-side
    /// drone-network state converges through the per-flight
    /// cancel wire path emitted by the server's `tick()`
    /// phase (broadcast filtered to recipients whose `assigned_worlds`
    /// covers either endpoint world of the affected flight).
    ///
    /// The per-world segment set comes from the public
    /// `core` API: every segment id from `core.segment_ids()` filtered
    /// to `core.world_for_segment(id) == Some(world_id)`, then
    /// `core.segment_arc(id)`. `segment_ids()`
    /// is world-major / ascending-`SegmentId`-within-world, so the
    /// filtered subset for one world is exactly that world's
    /// segment order, and
    /// the `(station_ref, network_id)` pairs are collected in
    /// deterministic order ⇒ a deterministic `cleanup_*` call sequence.
    ///
    /// [`DemandExpired`]: crate::messages::DemandExpired
    pub fn cascade_drone_state_for_removed_world(&mut self, core: &Universe, world_id: WorldId) {
        // Between-tick ingress: with a scheduler job in flight the
        // worker owns DroneNetwork state — see the panic-poisoning
        // contract on [`Self::tick`].
        assert!(
            !self.scheduler_job_in_flight,
            "cascade_drone_state_for_removed_world with a scheduler job in flight — a panic \
             escaped tick() and the pipeline is poisoned; drop the SpatialSim instead of \
             continuing (see SpatialSim::tick's panic contract)"
        );
        if !core.worlds().any(|w| w == world_id) {
            return;
        }

        // Snapshot (station_ref, network_id) pairs across ALL of the world's
        // segments first (read-only), then invoke the mut-self cleanup helper
        // per pair. The collect-all-then-clean shape is load-bearing for
        // byte-identity: `segment_ids()` is world-major / ascending, the
        // within-segment station order is `is_alive().iter_set_bits()`, and
        // the cleanup mutates only network/buffer state (never the station
        // arrays or `station_index` a later collect reads), so the cleanup
        // call sequence is deterministic.
        let mut to_clean: Vec<(SlotBankRef, DroneNetworkId)> = Vec::new();
        for seg_id in core.segment_ids() {
            if core.world_for_segment(seg_id) != Some(world_id) {
                continue;
            }
            to_clean.extend(self.collect_segment_stations_to_clean(core, seg_id));
        }

        for (station_ref, network_id) in to_clean {
            self.cleanup_drone_network_for_removed_station(core, network_id, station_ref);
        }
    }

    // === Transport Cost Configuration ===

    /// Registers a transport cost config and returns its ID.
    ///
    /// Soft-validates that the static-tick floor for the config
    /// strictly exceeds [`Self::drone_pipeline_delay`]; equality means
    /// the entire flight is in the no-rescind window — flights using
    /// the config cannot be cancelled mid-flight. Logged but not
    /// rejected.
    ///
    /// **Foot-gun:** a direct call is a **boot / single-player
    /// fixture** path. Mid-session in networked mode, register configs via the
    /// scheduled `SpatialUniverseOp::AddTransportCostConfig`
    /// (`ServerSubsystem::schedule_server_spatial_universe_mutation` /
    /// `ListenHost::schedule_server_spatial_universe_mutation`) — a direct call
    /// desyncs every connected mirror (no channel announces the new id, and the
    /// registries drift, so a later `network.transport_cost_config_id` read
    /// panics `registry.get` on a mirror).
    pub fn add_transport_cost_config(
        &mut self,
        config: TransportCostConfig,
    ) -> TransportCostConfigId {
        self.warn_transport_cost_config_below_apply_delay(&config);
        self.transport_cost_registry.add(config)
    }

    /// Replaces the transport cost config at the given ID.
    ///
    /// Returns `true` if the ID was valid, `false` otherwise.
    /// Soft-validation matches [`Self::add_transport_cost_config`].
    ///
    /// **Foot-gun:** boot / single-player fixture only. Mid-session
    /// in networked mode use the scheduled
    /// `SpatialUniverseOp::SetTransportCostConfig` (the research-driven config
    /// progression path) or every mirror's registry diverges.
    pub fn set_transport_cost_config(
        &mut self,
        id: TransportCostConfigId,
        config: TransportCostConfig,
    ) -> bool {
        self.warn_transport_cost_config_below_apply_delay(&config);
        self.transport_cost_registry.set(id, config)
    }

    /// Soft validation. Static-tick floors below or equal
    /// to `drone_pipeline_delay` mean the entire flight lives inside
    /// the no-rescind window; cancellation logic still executes but
    /// the supply chain can't observe a mid-flight kill before the
    /// drone has already landed. We log and continue rather than
    /// reject so existing tests with tiny tick budgets keep passing.
    fn warn_transport_cost_config_below_apply_delay(&self, config: &TransportCostConfig) {
        let min_static = config.local_static_ticks.min(config.global_static_ticks);
        if min_static <= self.drone_pipeline_delay {
            tracing::warn!(
                "TransportCostConfig static_ticks ({}) at or below drone_pipeline_delay \
                 ({}); flights using this config cannot be cancelled mid-flight",
                min_static,
                self.drone_pipeline_delay
            );
        }
    }

    /// Returns the configured wire-propagation budget for drone
    /// flight events. See the field-level docs on
    /// [`SpatialSim::drone_pipeline_delay`] for semantics.
    pub fn drone_pipeline_delay(&self) -> Ticks {
        self.drone_pipeline_delay
    }

    /// Sets the transport cost config ID for a drone network.
    ///
    /// This switches which config the network uses for cost calculations.
    /// Useful for upgrading a specific network to a faster config.
    ///
    /// **Foot-gun:** boot / single-player fixture only. Mid-session
    /// in networked mode use the scheduled
    /// `SpatialUniverseOp::SetDroneNetworkTransportCostConfig` (which also gates
    /// the network ref with the wire-ABA generation) or every mirror diverges.
    ///
    /// # Panics
    ///
    /// Panics if the network ID is not found. The wire apply arm pre-validates
    /// the ref (via [`Self::validate_drone_network_ref`]), so this panic path is
    /// unreachable through the scheduled op.
    pub fn set_drone_network_transport_cost_config(
        &mut self,
        network_id: DroneNetworkId,
        config_id: TransportCostConfigId,
    ) {
        self.drone_networks
            .get(network_id)
            .expect("drone network not found")
            .lock()
            .unwrap()
            .set_transport_cost_config_id(config_id);
        self.network_config_ids.insert(network_id, config_id);
    }

    /// Removes drone network `id` (the backing method behind
    /// [`crate::mutation::SpatialUniverseOp::RemoveDroneNetwork`]). Runs the
    /// removal recipe in two phases.
    ///
    /// **Phase 1 — the server-only demand-expiry sweep, before the drop**
    /// (`is_client_mirror()`-gated; products ride the wire so mirrors converge
    /// through them — the `RemoveWorld` cascade posture). Two classes of
    /// demander reservation are released, with **no flight dispositions
    /// anywhere**. *Pending demands* (accepted, never scheduled) get one
    /// `AgedOut` cancel each
    /// ([`DroneNetwork::expire_all_pending_demands_for_removal`]).
    /// *Decided-but-not-yet-enqueued flights* (this tick's `pending_outputs`,
    /// network `id`) get one `AgedOut` cancel each,
    /// flagged `target_never_enqueued` so the `pre_core`
    /// [`Self::enqueue_outputs`] suppression pre-pass drops the co-batched flight
    /// up front (no reservation / events / `active_flights` upsert) while the same
    /// cancel owns the demander release; both classes flow through the shared
    /// `target_never_enqueued` membership funnel (the `consume_structural`
    /// stamping precedent) into `pending_drone_demand_expirations`.
    /// *In-flight (already-emitted) flights are deliberately untouched* — their
    /// pre-enqueued segment-side legs complete deterministically on both peers
    /// against the surviving segments, and their network-side rows vanish with
    /// the object (only the server-only scheduler read them).
    ///
    /// **Phase 2 — the shared uniform drop, both peers**: remove `id` from
    /// `drone_networks` + `network_config_ids` — and **nothing else**.
    /// `active_flights` entries are deliberately NOT scrubbed (the registry is the
    /// server's live bounce-react lookup for in-flight flights, keyed by unique
    /// `CoreCorrelationId` so a re-minted network cannot collide;
    /// entries self-remove at each peer's own `Return` / cancel / margin sweep).
    /// Dangling `station_index.network_id` refs on surviving stations are the
    /// pre-add deferred-reference steady state (their future demands bin to a
    /// non-existent network and drop at each scheduler pass); a re-add re-mints
    /// the lowest freed id and re-binds them.
    ///
    /// The freed `DroneNetworkId` slot's generation bumps on the next
    /// `AddDroneNetwork` reuse (`DroneNetAlloc::allocate`) — the wire-ABA
    /// generation gate.
    ///
    /// **Foot-gun:** boot / single-player fixture only. Mid-session
    /// in networked mode remove a network via the scheduled
    /// `SpatialUniverseOp::RemoveDroneNetwork` (which gates the ref with the
    /// wire-ABA generation) or every mirror diverges.
    pub fn remove_drone_network(&mut self, core: &Universe, id: DroneNetworkId) {
        // Phase 1 — server-only demand-expiry sweep (the RemoveWorld posture:
        // products ride the wire, mirrors converge through them). Skipped
        // wholesale on a mirror, which has no `pending_outputs` and must not
        // locally emit CancelOps (they are never broadcast and would diverge
        // from the server's authoritative fan-out — the
        // `cleanup_drone_state_for_removed_segment` contract).
        if !self.is_client_mirror {
            let apply_at_tick = core.current_tick().wrapping_add(self.drone_pipeline_delay);
            // Class 1: pending (un-scheduled) demands.
            let mut sweep: Vec<CancelOp> = if let Some(arc) = self.drone_networks.get(id) {
                arc.lock()
                    .expect("drone network lock poisoned")
                    .expire_all_pending_demands_for_removal(apply_at_tick)
            } else {
                Vec::new()
            };
            // Class 1b: demands addressed to `id` still parked in segment
            // queues (emitted by demand-gen but not yet collected — the
            // one-collect-wide window). Their messages will bin-drop
            // harmlessly once the network is gone, but their demander-side
            // `pending_requests` reservations would leak toward the
            // safety-net deadline. Emit an AgedOut cancel per queued demand:
            // the release rides the wire and applies at the SAME tick on
            // every peer (a local queue-drain + release would be
            // peer-asymmetric — queue occupancy differs by pipeline
            // position). Read-only walk; the messages themselves are left
            // to bin-drop.
            for (_seg, spatial_mutex) in self.segment_spatial.iter() {
                let spatial = spatial_mutex.lock().expect("spatial lock poisoned");
                for (request_id, demander) in spatial
                    .drone_queues()
                    .queued_demand_requests_for_network(id)
                {
                    sweep.push(CancelOp {
                        correlation: request_id,
                        network_id: id,
                        flight_id: FlightId::NONE,
                        demander_segment: demander.segment,
                        disposition: FlightDisposition::AgedOut,
                        apply_at_tick,
                        flight: None,
                        // Never scheduled ⇒ absent from `pending_outputs`;
                        // the shared funnel below re-stamps uniformly anyway.
                        target_never_enqueued: false,
                    });
                }
            }
            // Class 2: decided-but-not-yet-enqueued flights of `id` in this
            // tick's `pending_outputs` (the one-tick pipeline's not-yet-enqueued
            // batch). The demander segment is the flight's receiving endpoint
            // (PUSH → dst, PULL → src), matching the enqueue-rejection composer.
            if let Some(outputs) = self.pending_outputs.as_ref() {
                for flight in outputs.flights.iter().filter(|f| f.network_id == id) {
                    let demander_segment = match flight.direction {
                        FlightDirection::Push => flight.dst.segment,
                        FlightDirection::Pull => flight.src.segment,
                    };
                    sweep.push(CancelOp {
                        correlation: flight.request_id,
                        network_id: id,
                        flight_id: flight.flight_id,
                        demander_segment,
                        disposition: FlightDisposition::AgedOut,
                        apply_at_tick,
                        flight: None,
                        // Re-stamped by the shared funnel below.
                        target_never_enqueued: false,
                    });
                }
            }
            // Stamp `target_never_enqueued` through the SAME membership funnel
            // the `consume_structural` cleanup uses: a cancel whose correlation
            // is a flight still sitting in `pending_outputs` is the suppression
            // partner the `pre_core` enqueue merge co-batches and drops. Class-1
            // (never-scheduled) correlations are absent from `pending_outputs`
            // ⇒ `false`; class-2 correlations are present ⇒ `true`.
            self.pending_drone_demand_expirations
                .extend(sweep.into_iter().map(|mut op| {
                    op.target_never_enqueued = self
                        .pending_outputs
                        .as_ref()
                        .is_some_and(|o| o.flights.iter().any(|f| f.request_id == op.correlation));
                    op
                }));
        }

        // Phase 2 — shared uniform drop (both peers): the two universe-universal
        // maps. `active_flights` is deliberately left intact — it is the
        // server's live correlation→flight lookup for the mid-flight bounce
        // reactions, and entries self-remove at each peer's own event applies.
        self.drone_networks.remove(id);
        self.network_config_ids.remove(id);

        // No supplier-cache or queue scrub: the capacity scatter repopulates
        // sub-caches from member stations regardless of network liveness (a
        // scrub can never be authoritative), queued messages bin-drop on
        // their own, and demand-gen's liveness gate (`network_config_ids`
        // occupancy — dropped above, in lockstep) is what stops post-remove
        // demand emission, exactly as it does pre-add for a deferred
        // reference. In-window reservations release via the class-1b wire
        // cancels above.
    }

    /// Returns a reference to the transport cost config registry.
    pub fn transport_cost_registry(&self) -> &TransportCostConfigRegistry {
        &self.transport_cost_registry
    }

    /// The transport-cost config id a drone network currently references, or
    /// `None` if the network id is unoccupied. Reads the `network_config_ids`
    /// lockstep cache (universe-universal state — shipped unfiltered in
    /// `SpatialUniverseContext` and op-maintained after), so it reads back
    /// identically on every peer that received the same op stream. `pub` for
    /// the lifecycle-parity integration tests.
    pub fn drone_network_config_id(
        &self,
        network_id: DroneNetworkId,
    ) -> Option<TransportCostConfigId> {
        self.network_config_ids.get(network_id).copied()
    }

    /// Applies one server-origin [`SpatialUniverseOp`](crate::mutation::SpatialUniverseOp)
    /// — the single apply body **both** peers run at the replicated
    /// `apply_at_tick` for lockstep determinism (the drone-tier analog of
    /// `factory_protocol::mutation::apply_universe_op`; no `ScheduledApplyHook`
    /// seam because the op's home crate — `factory-drone` — *is* the addon
    /// crate, so `core` is untouched).
    ///
    /// Every verdict reads **only** universe-universal state (the
    /// `transport_cost_registry`, the `drone_networks` occupied set + its
    /// generation sidecar, `network_config_ids`) — never `DroneNetwork` content
    /// (flights/demands/caches, which diverge on partially-subscribed mirrors) —
    /// so both peers reach the same verdict and mint the same id. Every failure
    /// is a **deterministic no-op + `tracing::warn!` identically on both peers**
    /// (the tier has no `Cancelled` escalation); apply-time is the authority
    /// (a pending earlier op can move "current" during the schedule→apply window,
    /// so schedule-time validation is best-effort UX only).
    ///
    /// `core` is threaded for the `RemoveDroneNetwork` demand-expiry sweep
    /// (`current_tick()` for the cancel `apply_at_tick`); the add/set arms do
    /// not read it.
    pub fn apply_spatial_universe_op(
        &mut self,
        core: &factory_core::world::Universe,
        op: crate::mutation::SpatialUniverseOp,
    ) {
        use crate::mutation::SpatialUniverseOp;
        match op {
            SpatialUniverseOp::AddTransportCostConfig { config } => {
                // Pure append; `len()` mint; read-after-apply on every peer
                // (registries seeded in lockstep + identical op stream ⇒
                // identical id). The `warn_transport_cost_config_below_apply_delay`
                // soft-check fires uniformly inside the backing call (its input
                // `drone_pipeline_delay` is context-shipped + ingress-clamped
                // identically). No wake — nothing sleeps on transport cost.
                let _id = self.add_transport_cost_config(config);
            }
            SpatialUniverseOp::SetTransportCostConfig { id, config } => {
                // Re-check bounds at apply (the deterministic authority): `set`
                // returns `false` on an out-of-range id ⇒ no-op-warn uniformly.
                // Replace-only keeps `registry.get` panic-free for every
                // already-referencing network. Unrestricted (a config change
                // only alters FUTURE trip-cost computations, read fresh per
                // scheduling pass) — no wake sweep.
                if !self.set_transport_cost_config(id, config) {
                    tracing::warn!(
                        "SpatialUniverseOp::SetTransportCostConfig: config id {:?} out of \
                         registry bounds (len {}) — no-op",
                        id,
                        self.transport_cost_registry.len(),
                    );
                }
            }
            SpatialUniverseOp::AddDroneNetwork {
                transport_cost_config_id,
            } => {
                // Re-check the config id is in bounds (a uniform verdict — else
                // the next scheduler pass panics on `registry.get`).
                if self
                    .transport_cost_registry
                    .try_get(transport_cost_config_id)
                    .is_none()
                {
                    tracing::warn!(
                        "SpatialUniverseOp::AddDroneNetwork: transport-cost config id {:?} out \
                         of registry bounds (len {}) — no-op",
                        transport_cost_config_id,
                        self.transport_cost_registry.len(),
                    );
                    return;
                }
                // Id-space guard (mirrors the `AddWorld` apply's guard;
                // one comparison): reject a mint whose index would collide
                // with the `DroneNetworkId::NONE` sentinel rather than
                // corrupting the id space. A reused free-list slot is always
                // below the sentinel, so exhaustion only arrives via the
                // growth path — astronomically unreachable, but every mint
                // ingress is covered.
                if self.drone_networks.peek_next_index() >= DroneNetworkId::NONE.0 as usize {
                    tracing::warn!(
                        "SpatialUniverseOp::AddDroneNetwork: drone-network id space exhausted \
                         — no-op",
                    );
                    return;
                }
                // Deterministic read-after-apply id (`DroneNetAlloc` mint:
                // lowest freed index, gen bump on reuse — identical on every
                // peer since map occupancy + free set are universe-universal
                // state). The backing call also inserts `network_config_ids` +
                // `backfill_station_coords` against each peer's own
                // `segment_spatial` (a partial mirror backfills only the
                // stations it knows — the scheduler-facing coord registry is
                // maintained the same way by the station-add mirror path
                // everywhere else; motivated divergence, out of every hash).
                let _id = self.add_drone_network_with_config(transport_cost_config_id);
            }
            SpatialUniverseOp::SetDroneNetworkTransportCostConfig {
                network_id,
                generation,
                config_id,
            } => {
                // Wire-ABA generation gate: a stale/missing network ref
                // (generation mismatch or freed slot) is a no-op-warn uniformly.
                if let Err(e) = self.validate_drone_network_ref(network_id, generation) {
                    tracing::warn!(
                        "SpatialUniverseOp::SetDroneNetworkTransportCostConfig: stale/missing \
                         network ref {:?} (claimed gen {}): {:?} — no-op",
                        network_id,
                        generation,
                        e,
                    );
                    return;
                }
                // Config bounds re-check (uniform verdict).
                if self.transport_cost_registry.try_get(config_id).is_none() {
                    tracing::warn!(
                        "SpatialUniverseOp::SetDroneNetworkTransportCostConfig: config id {:?} \
                         out of registry bounds (len {}) — no-op",
                        config_id,
                        self.transport_cost_registry.len(),
                    );
                    return;
                }
                // Both gates passed ⇒ the network exists at this id with this
                // generation, so the backing method's missing-network panic
                // path is unreachable (the wire arm never panics).
                self.set_drone_network_transport_cost_config(network_id, config_id);
            }
            SpatialUniverseOp::RemoveDroneNetwork {
                network_id,
                generation,
            } => {
                // Wire-ABA generation gate: a stale/missing network ref
                // (generation mismatch or an already-freed slot) is a
                // no-op-warn uniformly.
                // The gate reads only universe-universal state (the occupied
                // set + the generation sidecar), so both peers reach the same
                // verdict; the occupancy is re-checked by the gate's NotFound
                // arm, so no separate re-check is needed.
                if let Err(e) = self.validate_drone_network_ref(network_id, generation) {
                    tracing::warn!(
                        "SpatialUniverseOp::RemoveDroneNetwork: stale/missing network ref {:?} \
                         (claimed gen {}): {:?} — no-op",
                        network_id,
                        generation,
                        e,
                    );
                    return;
                }
                // The removal recipe: the server-only demand-expiry sweep
                // (skipped on mirrors, which converge through the wire cancels)
                // then the shared drop of the two maps. `active_flights` is
                // left intact.
                self.remove_drone_network(core, network_id);
            }
        }
    }
}

// =============================================================================
// Scheduler IPC
// =============================================================================

impl SpatialSim {
    /// Collects pending messages from all segments' drone queues.
    ///
    /// This pre-drains the pending buffers before the parallel phase,
    /// eliminating contention between segment and network threads.
    pub fn collect_pending_from_segments(&self, core: &Universe) -> CollectedPending {
        let mut collected = CollectedPending {
            capacity: Vec::new(),
            demand_requests: Vec::new(),
            dispatch_failures: Vec::new(),
        };
        // `all_segments_with_ids()` iterates in world-major /
        // ascending-`SegmentId`-within-world order — deterministic
        // collection order. The drone IPC queues
        // live on `SpatialSim.segment_spatial`; only the spatial
        // `Mutex` is touched here
        // (no segment lock needed — `collect` never reads `port_state`),
        // preserving the `&self` signature and the per-segment drain
        // order (capacity → demand_requests → dispatch_failures).
        for (seg_id, _segment_arc) in core.all_segments_with_ids() {
            let mut spatial = self
                .segment_spatial
                .get(&seg_id)
                .expect("segment_spatial entry missing")
                .lock()
                .expect("spatial lock poisoned");
            collected
                .capacity
                .extend(spatial.drone_queues_mut().drain_pending_capacity());
            collected
                .demand_requests
                .extend(spatial.drone_queues_mut().drain_pending_demand_requests());
            collected
                .dispatch_failures
                .extend(spatial.drone_queues_mut().drain_pending_dispatch_failures());
        }
        collected
    }

    // =================================================================
    // Supplier reconfiguration locks. Server-only, non-serialized.
    // Installed at schedule-accept, read by the player-mutation
    // accept-gate (`station_slot_reconfig_pending`), lazy-pruned at the
    // per-tick hand-off, removed on cancel / apply-fail / station-removal.
    // (The drone scheduler does not read this store — see
    // `docs/claude/reconfiguration-lockout.md`.)
    // =================================================================

    /// Installs a supplier-endpoint reconfiguration lock for a
    /// scheduled slot retype. Called at schedule-accept for each resolved
    /// (`Existing`-ref) reconfig op in a scheduled batch; the caller has
    /// already validated the station ref against core. `apply_at_tick` (`A`)
    /// is the scheduled mutation's apply tick; the player-mutation
    /// accept-gate then flags a conflicting client op on `(station, slot)`
    /// while the reconfig is pending (`A > current_tick`).
    ///
    /// Handle-scoped: two overlapping reconfigs on one slot install two locks
    /// (legal without the accept gate), and cancel / apply-fail cleanup
    /// removes exactly the affected one. Server-only by contract — never
    /// called on a client mirror (which runs no scheduler).
    pub fn install_reconfig_lock(
        &mut self,
        station: SlotBankRef,
        slot: SlotId,
        handle: ScheduledMutationHandle,
        apply_at_tick: Ticks,
    ) {
        self.reconfig_locks
            .insert((station, slot, handle), ReconfigLock { apply_at_tick });
    }

    /// Removes every reconfiguration lock installed under `handle`
    /// (across all stations/slots of one scheduled mutation). The cancel
    /// cleanup path: server-only ⇒ immediate removal is safe (a cancelled
    /// reconfig never applies, so the accept-gate can stop flagging ops on the
    /// slot). Apply-failure needs no call here — the failed reconfig's apply
    /// tick has passed, so the next-tick `prune_closed_reconfig_locks` hand-off
    /// drops the lock.
    pub fn remove_reconfig_locks_for_handle(&mut self, handle: ScheduledMutationHandle) {
        self.reconfig_locks.retain(|(_, _, h), _| *h != handle);
    }

    /// Number of installed reconfiguration locks. Observability hook
    /// for tests + the server-side leak debug-assert; not a gameplay API.
    #[doc(hidden)]
    pub fn reconfig_lock_count(&self) -> usize {
        self.reconfig_locks.len()
    }

    /// Player-mutation accept-gate reader: the latest `apply_at_tick`
    /// among open reconfiguration locks on slot `(station, slot)`, or `None`
    /// if the slot has no pending reconfiguration. "Open" means
    /// `apply_at_tick > current_tick` (scheduled, not yet applied). This
    /// accept-gate reader is the store's only consumer.
    ///
    /// The returned tick is the `retry_after_tick` the server hands the
    /// client in `SegmentMutationErrorKind::ReconfigInProgress`: the slot is
    /// free once *every* pending reconfig on it has applied, i.e. after the
    /// **max** apply tick (overlapping reconfigs are legal, [`Self::install_reconfig_lock`]).
    /// Reads the same server-only lock store; the conflict matrix that decides
    /// *which* ops consult this lives in `factory-server`. See
    /// `docs/claude/reconfiguration-lockout.md`.
    pub fn station_slot_reconfig_pending(
        &self,
        station: SlotBankRef,
        slot: SlotId,
        current_tick: Ticks,
    ) -> Option<Ticks> {
        self.reconfig_locks
            .iter()
            .filter(|((s, sl, _), lock)| {
                *s == station && *sl == slot && lock.apply_at_tick > current_tick
            })
            .map(|(_, lock)| lock.apply_at_tick)
            .max()
    }

    /// Station-granularity sibling of
    /// [`Self::station_slot_reconfig_pending`]: the latest open-lock
    /// `apply_at_tick` across **any** slot of `station`, or `None`. For ops
    /// that touch the whole station (`SetSlotBankLimitConfigId`) rather
    /// than one slot. Same `apply_at_tick > current_tick` window.
    pub fn station_reconfig_pending(
        &self,
        station: SlotBankRef,
        current_tick: Ticks,
    ) -> Option<Ticks> {
        self.reconfig_locks
            .iter()
            .filter(|((s, _, _), lock)| *s == station && lock.apply_at_tick > current_tick)
            .map(|(_, lock)| lock.apply_at_tick)
            .max()
    }

    /// Lazy-prunes the now-closed reconfiguration locks from the
    /// canonical store: a lock is removed iff `apply_at_tick < enqueue_tick` —
    /// its reconfiguration has already applied in core (before this hand-off),
    /// so it is no longer "in progress" for the player accept-gate. This is the
    /// **sole normal-apply removal** (cancel/disconnect remove by handle;
    /// station removal scrubs all of a station's locks).
    ///
    /// Runs EVERY tick at the `pre_core` hand-off — not only when a scheduler
    /// job is dispatched — so a network-less or otherwise-idle server cannot
    /// accumulate expired locks. On a client mirror / lock-free server the store
    /// is empty, so it is an O(1) no-op.
    ///
    /// The prune is pure store hygiene: the lock store's sole consumer is the
    /// player-mutation accept-gate (`station_slot_reconfig_pending` /
    /// `station_reconfig_pending`), and the drone scheduler does not read it.
    fn prune_closed_reconfig_locks(&mut self, enqueue_tick: Ticks) {
        self.reconfig_locks
            .retain(|_, lock| lock.apply_at_tick >= enqueue_tick);
    }

    /// Processes drone networks using pre-collected pending data.
    ///
    /// This variant does not access segments, enabling parallel execution
    /// with the segment phase — under the pipeline it runs on
    /// the persistent scheduler worker, overlapping the core wave.
    ///
    /// **Split clocks.** The pass is fed two
    /// explicit clocks instead of one ambient `current_tick`, because
    /// under the one-tick-deep pipeline the clock has two distinct
    /// consumers with different correct values:
    ///
    /// * `enqueue_tick` = **spawn_tick + 1** (the tick the outputs will
    ///   be enqueued at, known at hand-off) — feeds `set_tick` and
    ///   everything that inherits the network's `current_tick`: the
    ///   dispatch-tick stamping in `schedule_trips`/`fulfill_demand`,
    ///   the expiry `apply_at` composition and demand aging in
    ///   `expire_old_demands`, capacity-staleness comparisons, and the
    ///   dispatch-failure retry timestamps. Every output stamp is then
    ///   `≥ enqueue_tick + delay ≥ enqueue_tick + 1` — the documented
    ///   "future-stamped ≥ N+1" invariant (and the stale-key
    ///   asserts) hold verbatim at the enqueue tick.
    /// * `decide_tick` = **spawn_tick** — feeds `advance_flights`
    ///   ONLY, which KEEPS its today-position (last in the per-network
    ///   pass). `advance_flights(N)` therefore runs during tick N,
    ///   before the N→N+1 mutation-ingress window — exactly today's
    ///   relative order — so a removal in that window classifies a
    ///   boundary-tick flight (arrival == N+1) by the same
    ///   Outbound/Returning status it sees today.
    ///
    /// Rule for any future `current_tick` consumer inside
    /// `DroneNetwork`: `set_tick`-derived ⇒ `enqueue_tick`;
    /// `advance_flights` param ⇒ `decide_tick`.
    pub(crate) fn run_drone_networks_with_pending(
        drone_networks: &[(DroneNetworkId, Arc<Mutex<DroneNetwork>>)],
        collected: CollectedPending,
        enqueue_tick: Ticks,
        decide_tick: Ticks,
        drone_pipeline_delay: Ticks,
        transport_cost_registry: &TransportCostConfigRegistry,
    ) -> NetworkOutputs {
        // Scheduler decide-cost (`T_sched`) for the pipeline-overlap
        // analysis (GH #171). Runs on the `drone-scheduler` worker
        // thread, so a tracing capture shows it on its own track,
        // concurrent with `world_tick` (the core tick) — and
        // `decide_tick == world_tick.tick` for the tick they overlap, so
        // the two durations line up. Read one against the other to see
        // whether the scheduler fits inside the core tick (free under the
        // pipeline) or runs past it (scheduler-bound).
        let _span = info_span!(
            "scheduler_decide",
            networks = drone_networks.len(),
            decide_tick = decide_tick,
        )
        .entered();
        let mut outputs = NetworkOutputs::default();

        // Iterate the **real** `DroneNetworkId` carried per entry (from
        // `SpatialSim::drone_networks_iter`), NOT a re-derived
        // `enumerate()` index — `remove_drone_network` frees slots, so the
        // `DenseMap` has holes and an index would mis-map networks.
        // Bin the collected segment messages by `network_id` in one
        // stable pass up front, so each network reads its own bin in
        // O(log networks) instead of rescanning all three vectors.
        // `collected` is consumed here and dropped at return —
        // the scheduler's inputs are not echoed into `outputs`.
        let mut binned = collected.bin_by_network();
        for (network_id, network_arc) in drone_networks {
            let network_id = *network_id;
            // Take this network's bins. The stable partition preserves
            // each vector's original collected order (see `BinnedPending`),
            // so the scheduler's input order is byte-identical to the old
            // per-network filter.
            let (network_capacity, network_demand_requests, network_failures) =
                binned.take(network_id);

            let mut network = network_arc.lock().expect("lock poisoned");

            // Sync the network's tick to the STAMP clock (= the enqueue
            // tick, spawn + 1 under the pipeline) so age-based logic
            // (`expire_old_demands`), the supplier-cache decrement stamps
            // (`fulfill_demand`'s `decrement_capacity` / `_energy_reserve` at
            // `enqueue_tick`, `_drone_availability` at `dispatch_tick`), and
            // all output stamping compare against the tick the outputs will
            // actually be enqueued at (see the split-clock doc above).
            network.set_tick(enqueue_tick);

            // Handle dispatch failures from previous tick - re-schedule failed demands
            network.handle_dispatch_failures(&network_failures);

            // Ingest capacity updates
            network.ingest_capacity_updates(&network_capacity);

            // Look up this network's transport cost config
            let cost_config = transport_cost_registry.get(network.transport_cost_config_id());

            // Ingest demand requests and run scheduling. No reconfiguration
            // lock gates the route here — a mid-flight supplier retype is
            // handled by the withdraw-bounce backstop instead.
            network.ingest_demand_requests(&network_demand_requests);
            let new_flights = network.schedule_trips(cost_config, drone_pipeline_delay);
            outputs.flights.extend(new_flights);

            // Drop pending demands that aged past the network expiry and route a
            // DemandExpired back to each originating segment so it can release
            // the slot reservation. Threshold must be < segment-side
            // DEMAND_REQUEST_TIMEOUT so this path fires before the segment's
            // safety-net sweep.
            outputs
                .demand_expirations
                .extend(network.expire_old_demands(
                    crate::policy::NETWORK_DEMAND_EXPIRY_TICKS,
                    drone_pipeline_delay,
                ));

            // Advance flight state machine (Outbound → Returning → completed).
            // No longer emits CargoDelivery / DroneReturn — those side-effects
            // are driven entirely by the per-segment apply queue populated
            // from each FlightInfo broadcast.
            //
            // LIFECYCLE clock: kept last in the pass, fed the
            // spawn tick (`decide_tick`), preserving boundary-tick
            // disposition
            // classification against the mutation-ingress window (see
            // the split-clock doc above).
            network.advance_flights(decide_tick);
        }

        outputs
    }

    /// Hands this tick's frozen scheduler job to the
    /// persistent worker, lazily spawning it on the first server-mode
    /// call. The worker computes
    /// [`Self::run_drone_networks_with_pending`] on the job while the
    /// driver thread proceeds through the core wave; `post_core`'s
    /// [`Self::recv_scheduler_outputs`] blocks on the result. Never
    /// called on a client mirror.
    fn hand_off_scheduler_job(&mut self, job: SchedulerJob) {
        // Unconditional (not debug_assert): a release-mode double
        // hand-off would queue two jobs and permanently skew the
        // result barrier to returning stale outputs — silent lockstep
        // corruption, the worst failure class. Unreachable through the
        // production driver (single hand-off site in `pre_core`,
        // single join site at the `post_core` tail); this guards
        // embedder/driver regressions, and a `bool` check is free at
        // this once-per-tick altitude.
        assert!(
            !self.scheduler_job_in_flight,
            "scheduler hand-off with a job already in flight — post_core's join did not run"
        );
        if self.scheduler_worker.is_none() {
            let (job_tx, job_rx) = mpsc::channel::<SchedulerJob>();
            let (out_tx, out_rx) = mpsc::channel::<NetworkOutputs>();
            let handle = std::thread::Builder::new()
                .name("drone-scheduler".into())
                .spawn(move || {
                    // Parked on `recv` between jobs; exits when the
                    // driver drops `tx` (SchedulerWorker::drop).
                    while let Ok(job) = job_rx.recv() {
                        let SchedulerJob {
                            collected,
                            networks,
                            enqueue_tick,
                            decide_tick,
                            delay,
                            registry,
                        } = job;
                        let outputs = SpatialSim::run_drone_networks_with_pending(
                            &networks,
                            collected,
                            enqueue_tick,
                            decide_tick,
                            delay,
                            &registry,
                        );
                        if out_tx.send(outputs).is_err() {
                            break;
                        }
                    }
                })
                .expect("failed to spawn the drone-scheduler worker thread");
            self.scheduler_worker = Some(SchedulerWorker {
                tx: Some(job_tx),
                rx: Mutex::new(out_rx),
                handle: Some(handle),
            });
        }
        let send_result = self
            .scheduler_worker
            .as_ref()
            .expect("scheduler worker just ensured")
            .tx
            .as_ref()
            .expect("scheduler worker tx taken only by Drop")
            .send(job);
        if send_result.is_err() {
            // The worker's receive loop only exits when the driver
            // drops the sender (still held) or the thread died — i.e.
            // it panicked. Join + re-raise the worker's own payload
            // instead of masking the root cause behind a channel
            // error.
            self.propagate_scheduler_worker_panic("job hand-off");
        }
        self.scheduler_job_in_flight = true;
    }

    /// The scheduler worker's channel closed while the driver still
    /// holds its ends — the worker thread is dead, which means it
    /// panicked mid-job. Join the thread and re-raise its actual
    /// panic payload on the driver thread, so the root cause surfaces
    /// at the failure site instead of a generic channel-disconnect
    /// `expect` (with the real message only on stderr via the default
    /// panic hook).
    fn propagate_scheduler_worker_panic(&mut self, during: &str) -> ! {
        let mut worker = self
            .scheduler_worker
            .take()
            .expect("propagate_scheduler_worker_panic requires a spawned worker");
        let handle = worker
            .handle
            .take()
            .expect("scheduler worker handle taken only here or by Drop");
        // Drop the remaining channel ends now; the handle was taken,
        // so `SchedulerWorker::drop` joins nothing.
        drop(worker);
        match handle.join() {
            Err(payload) => std::panic::resume_unwind(payload),
            Ok(()) => unreachable!(
                "drone-scheduler worker exited cleanly during {during} — its loop only \
                 returns when the driver drops the job sender, which is still held"
            ),
        }
    }

    /// `true` between `pre_core`'s scheduler hand-off and `post_core`'s
    /// result barrier — exactly one job is on the worker's channel.
    /// Always `false` at tick boundaries (the barrier is the last
    /// statement of `post_core`) and on client mirrors / network-free
    /// servers (no hand-off). Diagnostics / test-teeth accessor.
    pub fn scheduler_job_in_flight(&self) -> bool {
        self.scheduler_job_in_flight
    }

    /// The pipeline barrier — blocks (a channel `recv`, NOT a
    /// thread join; the worker thread is persistent and parks between
    /// jobs) until the worker finishes this tick's job, and stashes the
    /// decided outputs in [`Self::pending_outputs`] for the next tick's
    /// `pre_core` enqueue. No-op when no job is in flight (client
    /// mirrors; a server tick always hands off in `pre_core`). Called
    /// at the `post_core` tail, after `sync_capacity_and_swap` — the
    /// worker therefore never RUNS between ticks (no contention with
    /// the between-tick mutation-ingress window, and saves never
    /// observe an in-flight job).
    fn recv_scheduler_outputs(&mut self) {
        if !self.scheduler_job_in_flight {
            return;
        }
        self.scheduler_job_in_flight = false;
        let recv_result = self
            .scheduler_worker
            .as_ref()
            .expect("a job in flight implies a spawned worker")
            .rx
            .lock()
            .expect("scheduler worker rx lock poisoned")
            .recv();
        let outputs = match recv_result {
            Ok(outputs) => outputs,
            // The worker died with a job in flight ⇒ it panicked:
            // join + re-raise the real payload on the driver thread.
            Err(_) => self.propagate_scheduler_worker_panic("result barrier"),
        };
        // Normalize all-empty results to `None` (≡ by construction:
        // the enqueue side does `take().unwrap_or_default()`). Keeps
        // the serialized pipeline state from being a gratuitous
        // full-blob hash divergence in the no-network case; see
        // `NetworkOutputs::is_empty` for the precise claim.
        self.pending_outputs = if outputs.is_empty() {
            None
        } else {
            Some(outputs)
        };
    }

    /// Syncs drone state at the barrier between phases.
    ///
    /// Server's local segments are sourced exclusively from
    /// [`FlightInfo`] (via the per-segment apply queue) and the
    /// self-contained `CancelOp` (via the universe-level apply queue).
    /// Both kinds also ride the wire to clients via the per-flight
    /// broadcast filter; the client's `apply_drone_outputs` reaches
    /// the same `SpatialSim::enqueue_flight_events` /
    /// `SpatialSim::queue_cancel` entry-points so server and client
    /// apply on the same tick from the same self-contained op
    /// (lockstep at every drone_pipeline_delay).
    ///
    /// Borrows `outputs` so the caller can keep ownership for
    /// downstream per-client wire fan-out — every payload field is
    /// `Copy`, so we iterate without consuming.
    /// The single ordered spatial→core handoff: routes
    /// the scheduler's `outputs` (flight events + self-contained
    /// `CancelOp`s) onto the server's own segments. Called from
    /// `pre_core` immediately after the pending-outputs take +
    /// cleanup-merge and **before** the closed core tick's
    /// cancel-drain/effect-drain.
    /// Ordering invariant: every enqueued
    /// effect/cancel is future-stamped (`≥ N+1`; `drone_pipeline_delay`
    /// floored ≥ 1) so neither this tick's `drain_effects_at(N)` nor
    /// the cancel `remove(&N)` observes it; `SpatialSim::cancel` reads
    /// no `active_flights`; the fresh `active_flights` upsert is not
    /// GC-eligible. The capacity/swap half is the separate post-core
    /// [`Self::sync_capacity_and_swap`].
    ///
    /// **The pipelined bundle pre-pass.** `outputs` were
    /// decided against LAST tick's state (the one-tick-deep pipeline),
    /// so before any reservation a deterministic bundle-level pre-pass
    /// re-validates the batch against live state, in order:
    /// (a) **suppression** — drop flights whose correlation matches a
    /// same-batch cancel flagged `target_never_enqueued` (a between-tick
    /// removal cleanup saw the flight in `pending_outputs`; the cleanup
    /// cancel owns the demander release, and running the validity
    /// tripwire on these would loud-fail on the expected removed-target
    /// case, so they are dropped first);
    /// (b) the **validity** pre-pass
    /// (`Self::reject_invalid_flight_targets`);
    /// (c) the **availability gate** —
    /// `u32::from(available) >= u32::from(pending_dispatches) +
    /// accepted_this_batch + 1` per `(owner, mode)`, the same
    /// accounting as the player drone-count mutation floor, so a
    /// between-tick
    /// drone-count reduction invisible to the decide pass rejects here
    /// instead of tripping the dispatch-time phantom-flight gate.
    ///
    /// Every rejected flight (validity / availability / power-gate
    /// / outgoing-cargo failure — NOT suppression, whose cleanup cancel
    /// already owns the release) composes one AgedOut-class rejection
    /// `CancelOp` (`flight: None`, `target_never_enqueued: true`,
    /// `apply_at = enqueue_tick + drone_pipeline_delay`), composed ONCE
    /// from the final rejected set in original flight order and pushed
    /// into the same `outputs.demand_expirations` batch — reusing the
    /// existing AgedOut demander release verbatim on both peers.
    /// Finally `outputs.flights` **retains only the accepted
    /// set**: the wire fans out exactly what was enqueued, so client
    /// batch symmetry holds by construction and the client's per-flight
    /// checks remain defense-in-depth only.
    ///
    /// Returns the rejected flights' `(network_id, flight_id,
    /// request_id)` triples in original flight order (suppressed
    /// included) — the caller retires their network-side rows via
    /// [`DroneNetwork::retire_rejected_flight`] while the networks are
    /// still driver-owned.
    pub fn enqueue_outputs(
        &mut self,
        core: &Universe,
        outputs: &mut NetworkOutputs,
    ) -> Vec<(DroneNetworkId, FlightId, RequestId)> {
        let _span = info_span!("sync_phase").entered();

        // Bucket flight events by target
        // segment before per-segment apply: one BTreeMap per
        // `enqueue_outputs`
        // call (= per tick), one lock acquisition per touched
        // segment per call (NOT per flight — `closed-core-boundary.md`
        // §6 names the per-flight `BTreeMap` pattern as the
        // anti-pattern:
        // "Batch effects by target segment before apply — touch each
        // segment's lock + cache lines once per tick, not once per
        // flight"). For high-flight scenarios the unique
        // segment count is typically << the flight count.
        //
        // Determinism: each per-segment Vec's push order is the
        // flight order (we iterate `outputs.flights` in order and
        // append to each touched segment's bucket as we go), so the
        // post-tick state of every `effect_apply_queue` /
        // `scheduler_apply_queue` is flight-ordered, and
        // `enqueue_outputs`
        // runs sequentially in `SpatialSim::pre_core` (a single addon
        // hook); no concurrent contention with other tick-time
        // work on the same segments.
        // ===== Bundle pre-pass (a): suppression. A same-batch
        // cancel flagged `target_never_enqueued` was composed by a
        // between-tick removal cleanup that saw its flight sitting in
        // `pending_outputs` (the cleanup-merge precedes this call, so
        // the pair is always co-batched). Drop the flight up-front: no
        // reservation, no events, no `active_flights` upsert, and NO
        // rejection cancel (the flagged cleanup cancel already owns the
        // demander release — one cancel per correlation). Suppressed
        // flights are excluded from the validity pass below; its
        // dead-station `debug_assert!` would loud-fail on this expected
        // removed-target case.
        let suppressed: HashSet<RequestId> = outputs
            .demand_expirations
            .iter()
            .filter(|c| c.target_never_enqueued)
            .map(|c| c.correlation)
            .collect();

        // ===== Pre-pass (b) — validate-then-act:
        // reject (before Pass 1 reserves its energy) any flight whose
        // owner / supplier / demander station is dead/OOB on a segment
        // we hold, so a reservation is never taken for a flight that
        // would later be dropped (no orphan) and no `.expect()` panics
        // in release. The helper owns the dev-loud `debug_assert!` and
        // is scoped to held-segment stations only; a target whose
        // *segment* is absent falls through to the existing Pass-1
        // owner-`else` / substrate-skip handling (see its doc). Happy
        // path: all valid ⇒ empty set ⇒ the gate has no effect.
        // Pass 1 (below) skips `rejected_flights` before
        // reserving; Pass 2 skips them too. The
        // helper buckets all flights' targets by segment and locks each
        // held segment once (not per flight); `mut`
        // because the availability gate + Pass 1 add rejections below.
        let mut rejected_flights: HashSet<RequestId> = Self::reject_invalid_flight_targets(
            core,
            outputs
                .flights
                .iter()
                .filter(|f| !suppressed.contains(&f.request_id)),
        );
        rejected_flights.extend(suppressed.iter().copied());

        // ===== Pre-pass (c) — the availability gate:
        // a between-tick drone-count reduction (or a
        // same-window competing commit) is invisible to the decide pass
        // that ran one tick ago, and the player drone-count mutation
        // floor cannot count
        // decided-but-unenqueued flights (server-only data; the floor
        // runs on both peers). Re-check live availability per flight,
        // in original flight order, against the owner's reservoir minus
        // already-enqueued unfired Dispatches minus earlier same-batch
        // accepts. Widened u32 comparison — no chained u16 subtraction.
        // An owner whose spatial entry is missing (segment absent) is
        // not this gate's concern: Pass 1's owner-absent arm rejects it
        // below. Reservoir values are pre-read with one spatial lock
        // per unique owner segment; stable during the pre-pass (no
        // mutator runs between — `enqueue_outputs` is sequential in
        // `pre_core`). The read deliberately precedes Section 3's
        // scheduler-event drain, so a Return due THIS tick is not yet
        // credited to `available` — the gate is conservative (a flight
        // satisfiable only after this tick's Return is rejected; the
        // demander re-requests). Moving the read after the drain would
        // silently change accepted sets across peers' replays.
        let mut reservoir: BTreeMap<(SegmentId, SlotBankId, TransportMode), (u16, u16)> =
            BTreeMap::new();
        {
            let mut keys_per_segment: BTreeMap<SegmentId, Vec<(SlotBankId, TransportMode)>> =
                BTreeMap::new();
            for flight in &outputs.flights {
                if rejected_flights.contains(&flight.request_id) {
                    continue;
                }
                keys_per_segment
                    .entry(flight.src.segment)
                    .or_default()
                    .push((flight.src.local, flight.transport_mode));
            }
            for (seg_id, keys) in keys_per_segment {
                let Some(spatial_mut) = self.segment_spatial.get(&seg_id) else {
                    continue;
                };
                let spatial = spatial_mut.lock().expect("spatial lock poisoned");
                for (station, mode) in keys {
                    reservoir.entry((seg_id, station, mode)).or_insert_with(|| {
                        (
                            spatial
                                .station_index()
                                .available_drones_for_mode(station, mode),
                            spatial.count_pending_dispatches(station, mode),
                        )
                    });
                }
            }
        }
        let mut accepted_this_batch: BTreeMap<(SegmentId, SlotBankId, TransportMode), u32> =
            BTreeMap::new();
        for flight in &outputs.flights {
            if rejected_flights.contains(&flight.request_id) {
                continue;
            }
            let key = (flight.src.segment, flight.src.local, flight.transport_mode);
            let Some(&(available, pending)) = reservoir.get(&key) else {
                continue;
            };
            let accepted = accepted_this_batch.entry(key).or_insert(0);
            // == `available >= pending + accepted + 1`
            // (widened-u32 form), written as `>` per clippy.
            if u32::from(available) > u32::from(pending) + *accepted {
                *accepted += 1;
            } else {
                rejected_flights.insert(flight.request_id);
            }
        }
        // Pass 1 — the power-source commit gate + the
        // owner-generation capture, bucketed by owner (`src`) segment
        // (the energy payer in both directions), flights in original
        // order; one spatial + one segment lock per unique owner
        // segment (sequential, never nested). Per non-rejected flight:
        //  * `energy_cost == 0` — unpowered trip: NONE stamp stays, no
        //    gate, no ledger entry (and no drain will be enqueued).
        //  * `energy_cost > 0` — ONE authoritative read of the live
        //    `power_source` link at this commit position, then the
        //    gate `charge(live) − ledger(outstanding) ≥ cost` under
        //    the owner segment lock, so `(link, charge, ledger)` are
        //    mutually consistent. Pass ⇒ stamp the flight's wire
        //    payload in place (the batch fans out post-retain, so the
        //    wire carries the committed stamp), record the network-row
        //    stamp (applied after the lock loop — no nested
        //    segment→network locks), and insert the server-only ledger
        //    entry keyed at the drain's apply tick (`dispatch_tick`) —
        //    later same-batch commits against the same buffer see it.
        //    Fail (link `None`/generation-dead, or insufficient
        //    uncommitted charge) ⇒ reject through the existing
        //    rejected-flight path, QUIETLY: unlike the pre-core
        //    reserve, mid-window decreases are legal (the
        //    `Immediate`-lane `DrainPowerBuffer` op and a second
        //    drone network sharing the buffer can both spend charge
        //    between the decide pass and this commit), so a gate miss
        //    is an expected race, not a desync tripwire — the
        //    demander re-requests next broadcast.
        // The owner-station generation is captured under the same
        // segment lock (stashed by `request_id` for Pass 2's
        // Dispatch/Return stamps, as before).
        let mut owner_generations: BTreeMap<RequestId, SlotBankGeneration> = BTreeMap::new();
        let mut owner_buckets: BTreeMap<SegmentId, Vec<usize>> = BTreeMap::new();
        for (i, flight) in outputs.flights.iter().enumerate() {
            if rejected_flights.contains(&flight.request_id) {
                continue;
            }
            owner_buckets.entry(flight.src.segment).or_default().push(i);
        }
        // Network-row stamps, applied after the per-segment loop.
        let mut network_stamps: Vec<(
            DroneNetworkId,
            FlightId,
            RequestId,
            PowerBufferId,
            PowerBufferGeneration,
            CompactEnergy,
        )> = Vec::new();
        for (seg_id, flight_indices) in &owner_buckets {
            let Some(seg_arc) = core.segment_arc(*seg_id) else {
                // Owner segment vanished mid-tick — reject every flight
                // bucketed under it. The substrate / spatial / registry
                // passes below skip these by `request_id`.
                for &i in flight_indices {
                    rejected_flights.insert(outputs.flights[i].request_id);
                }
                continue;
            };
            // The authoritative link reads — one spatial lock per owner
            // segment, dropped before the segment lock below (the
            // house no-nested-locks discipline; `enqueue_outputs` is
            // sequential in `pre_core`, so the two reads stay mutually
            // consistent).
            let links: Vec<Option<(PowerBufferId, PowerBufferGeneration)>> =
                match self.segment_spatial.get(seg_id) {
                    Some(m) => {
                        let sp = m.lock().expect("spatial lock poisoned");
                        flight_indices
                            .iter()
                            .map(|&i| {
                                sp.station_index()
                                    .power_source(outputs.flights[i].src.local)
                            })
                            .collect()
                    }
                    None => vec![None; flight_indices.len()],
                };
            let seg = seg_arc.lock().expect("segment lock poisoned");
            for (bi, &i) in flight_indices.iter().enumerate() {
                let (request_id, src_local, energy_cost, dispatch_tick, network_id, flight_id) = {
                    let f = &outputs.flights[i];
                    (
                        f.request_id,
                        f.src.local,
                        f.energy_cost,
                        f.dispatch_tick,
                        f.network_id,
                        f.flight_id,
                    )
                };
                // Owner gen captured under the same lock the gate
                // reads charge under. Used for the spatial Dispatch
                // + Return stamps in Pass 2 below.
                let owner_gen = seg
                    .port_state()
                    .slot_banks()
                    .generation(src_local.idx())
                    .unwrap_or_else(|| {
                        // Fail-soft: unreachable (pre-pass
                        // validated the owner live); release-safe.
                        debug_assert!(
                            false,
                            "owner station idx {} OOB at flight commit \
                             (pre-pass should have rejected)",
                            src_local.idx()
                        );
                        SlotBankGeneration::ZERO
                    });
                owner_generations.insert(request_id, owner_gen);
                if energy_cost == 0 {
                    // Unpowered trip — NONE stamp stays on the payload.
                    continue;
                }
                // Gate: live link, live buffer generation, then
                // uncommitted charge ≥ cost (u64 so the ledger sum
                // cannot overflow the compare).
                let target = links[bi].filter(|&(buffer, generation)| {
                    seg.power_buffer_arrays().generation_of(buffer) == Some(generation)
                });
                let Some((buffer, generation)) = target else {
                    rejected_flights.insert(request_id);
                    continue;
                };
                let charge = seg.power_buffer_arrays().charge(buffer).unwrap_or(0) as u64;
                let outstanding = self.power_ledger_outstanding(*seg_id, buffer);
                if charge < outstanding.saturating_add(energy_cost as u64) {
                    rejected_flights.insert(request_id);
                    continue;
                }
                // Commit: ledger entry + carried wire stamp +
                // deferred network-row stamp.
                self.power_drain_ledger
                    .entry((*seg_id, buffer))
                    .or_default()
                    .insert(request_id, (dispatch_tick, energy_cost));
                outputs.flights[i].power_source = buffer;
                outputs.flights[i].power_source_generation = generation;
                network_stamps.push((
                    network_id,
                    flight_id,
                    request_id,
                    buffer,
                    generation,
                    energy_cost,
                ));
            }
        }
        // Network-row stamps (the restore ledger rebuild's source) —
        // applied post-loop so no segment lock is held across the
        // network mutex. The networks are driver-owned here (the
        // scheduler hand-off happens after `enqueue_outputs`), so the
        // locks are uncontended. A flight later rejected by Pass 1.5
        // keeps its row stamp harmlessly: the row is retired (freed)
        // by the caller and `power_ledger_entries` reads active rows
        // only.
        for (network_id, flight_id, request_id, buffer, generation, energy_cost) in network_stamps {
            if let Some(arc) = self.drone_networks.get(network_id) {
                arc.lock()
                    .expect("drone network lock poisoned")
                    .stamp_flight_power_source(
                        flight_id,
                        request_id,
                        buffer,
                        generation,
                        energy_cost,
                    );
            }
        }

        // Pass 1.5 — reserve outgoing cargo, bucketed by SUPPLIER
        // segment (= `target_station_for(Withdraw).0`: `src` for PUSH,
        // `dst` for PULL — distinct from the owner/`src` segment Pass 1
        // buckets for energy). Mirrors energy's checked reserve: the
        // supplier cache is only refreshed every `CAPACITY_BROADCAST_INTERVAL`
        // ticks, so a belt can drain the live slot between broadcasts and
        // the scheduler then commits against stale availability — the live
        // `available_to_supply` is re-checked here. Skips flights already
        // rejected (dead station / vanished owner / energy-fail in Pass 1).
        // A flight whose item reserve fails is added to `rejected_flights`
        // AND `item_reserve_failed` so Pass 1.6 rolls back its energy.
        // Supplier-segment-ABSENT flights are not bucketed for reserve here
        // (segment_arc None) ⇒ no reserve, no reject — the pre-existing
        // partial-apply (see `reject_invalid_flight_targets`'s scope
        // note); the substrate `Withdraw`
        // enqueue below skips the absent segment too.
        let mut outgoing_reservations_per_segment: BTreeMap<SegmentId, Vec<&FlightInfo>> =
            BTreeMap::new();
        for flight in &outputs.flights {
            if rejected_flights.contains(&flight.request_id) {
                continue;
            }
            let (supplier_seg, _) = target_station_for(EffectKind::Withdraw, flight);
            outgoing_reservations_per_segment
                .entry(supplier_seg)
                .or_default()
                .push(flight);
        }
        let mut item_reserve_failed: Vec<&FlightInfo> = Vec::new();
        // Malformed flights (dead/OOB supplier slot on a held segment)
        // collected so their `debug_assert!` tripwire fires AFTER every
        // segment lock is released (no-poison) — mirrors
        // `reject_invalid_flight_targets`'s deferred-assert pattern.
        let mut invalid_slot_flights: Vec<&FlightInfo> = Vec::new();
        for (seg_id, flights) in &outgoing_reservations_per_segment {
            if let Some(seg_arc) = core.segment_arc(*seg_id) {
                let mut seg = seg_arc.lock().expect("segment lock poisoned");
                for &flight in flights {
                    match Self::reserve_flight_outgoing(&mut seg, flight) {
                        OutgoingReserveOutcome::Reserved => {}
                        // EXPECTED belt race (see the note in
                        // `enqueue_flight_events`): a belt drained the live
                        // supply slot between the periodic capacity broadcasts,
                        // so the scheduler committed against stale availability.
                        // Drop it (Pass 1.6 rolls back its energy); the demander
                        // re-requests next broadcast.
                        OutgoingReserveOutcome::Insufficient => {
                            rejected_flights.insert(flight.request_id);
                            item_reserve_failed.push(flight);
                        }
                        // Supply slot re-typed between decision and enqueue:
                        // same quiet drop + energy rollback as Insufficient (a
                        // user-reconfig race, not malformed), so the type-blind
                        // withdraw never commits cross-item.
                        OutgoingReserveOutcome::ItemTypeMismatch => {
                            rejected_flights.insert(flight.request_id);
                            item_reserve_failed.push(flight);
                        }
                        // Malformed flight (dead/OOB slot on a held segment the
                        // pre-pass does not catch at the slot level): same
                        // drop + energy rollback, plus a deferred tripwire.
                        OutgoingReserveOutcome::InvalidSlot => {
                            rejected_flights.insert(flight.request_id);
                            item_reserve_failed.push(flight);
                            invalid_slot_flights.push(flight);
                        }
                    }
                }
            }
            // else: supplier segment absent — pre-existing partial-apply.
        }
        // Dev-loud tripwire for any malformed (dead/OOB-slot) flight,
        // fired with NO segment lock held (no-poison).
        for flight in &invalid_slot_flights {
            debug_assert!(
                false,
                "supplier slot dead/OOB on a held segment at outgoing reserve \
                 (the pre-pass validates the station, not the slot) — flight {:?}",
                flight.request_id
            );
        }
        // Pass 1.6 — drop the server-only ledger entries for flights
        // whose outgoing reserve failed (rare stale-cache over-commit),
        // so a dropped flight's committed energy stops gating later
        // commits. No segment lock needed (nothing was reserved in
        // core); the rejected flight enqueues no drain and
        // is retained out of the wire batch, its Pass-1 wire stamp
        // never leaving this function.
        for &flight in &item_reserve_failed {
            if !flight.power_source.is_none() {
                self.power_ledger_remove(
                    flight.src.segment,
                    flight.power_source,
                    flight.request_id,
                );
            }
        }

        // ===== Rejection cancels: the
        // rejected set is final here (validity + availability +
        // power-gate + outgoing-cargo failures). Compose ONE
        // AgedOut-class `CancelOp` per rejected flight, in original
        // flight order — `flight: None` (nothing was enqueued; AgedOut's
        // existing `flight_id == NONE ⇒ step-2 return` shape),
        // `target_never_enqueued: true`, applying at `enqueue_tick +
        // drone_pipeline_delay`. Pushed into the same batch so it rides
        // the wire AND the queue_cancel loop below: the AgedOut
        // demander arm releases `pending_requests` + `reserved_incoming`
        // and wakes the station on both peers at the same stamped tick
        // — the EXISTING primary cancellation machinery, not new
        // rollback machinery. Without this, a routine rejection's
        // dangling pending entry would age into the debug-fatal
        // message-loss sweep (`DEMAND_REQUEST_TIMEOUT`). Suppressed
        // flights are skipped — their flagged cleanup cancel already
        // owns the release (one cancel per correlation).
        let rejection_apply_at = core.current_tick().wrapping_add(self.drone_pipeline_delay);
        let rejection_cancels: Vec<CancelOp> = outputs
            .flights
            .iter()
            .filter(|f| {
                rejected_flights.contains(&f.request_id) && !suppressed.contains(&f.request_id)
            })
            .map(|f| {
                let demander_segment = match f.direction {
                    FlightDirection::Push => f.dst.segment,
                    FlightDirection::Pull => f.src.segment,
                };
                CancelOp {
                    correlation: f.request_id,
                    network_id: f.network_id,
                    flight_id: FlightId::NONE,
                    demander_segment,
                    disposition: FlightDisposition::AgedOut,
                    apply_at_tick: rejection_apply_at,
                    flight: None,
                    target_never_enqueued: true,
                }
            })
            .collect();
        outputs.demand_expirations.extend(rejection_cancels);

        // Pass 2 — collect substrate + spatial events + render
        // registry upserts only for flights whose reservation succeeded.
        // A rejected flight is dropped wholesale (no substrate effects,
        // no spatial scheduler events, no `active_flights` upsert).
        //
        // The substrate bucket
        // carries `(tick, kind, usize)` triples (the `usize` indexes
        // `outputs.flights`) rather than
        // pre-built `EnqueuedEffect`s, so the per-segment enqueue lock
        // loop below can read `slot_banks.generation(target)` and
        // stamp it onto the `CoreEffect` at construction time. The read is
        // deferred into that lock so the stamp is captured against the exact
        // slot the effect targets, and to avoid a second
        // `slot_banks.generation` read per-bucket outside the lock.
        // Today that is consistency / future-proofing, not a live-race
        // guard: structural mutations are between-tick (`commit_segment_batch`)
        // and `enqueue_outputs` runs sequentially in `SpatialSim::pre_core`,
        // so no concurrent mutator exists during the call — the "parallel
        // mutator" it also covers is hypothetical, for if per-segment
        // parallelism is ever introduced.
        let mut substrate_per_segment: BTreeMap<SegmentId, Vec<(Ticks, EffectKind, usize)>> =
            BTreeMap::new();
        let mut spatial_per_segment: BTreeMap<SegmentId, Vec<(Ticks, SchedulerApplyEvent)>> =
            BTreeMap::new();
        for (flight_idx, flight) in outputs.flights.iter().enumerate() {
            if rejected_flights.contains(&flight.request_id) {
                continue;
            }
            // Look up the owner gen captured in Pass 1. Must be
            // Some — we just inserted it for every non-rejected flight.
            let owner_gen = *owner_generations
                .get(&flight.request_id)
                .expect("owner generation must be captured for every non-rejected flight");
            self.collect_flight_events(
                flight,
                flight_idx,
                owner_gen,
                &mut substrate_per_segment,
                &mut spatial_per_segment,
            );
        }

        // Substrate effects — one segment lock per unique segment.
        // Capture `station_generation` for each effect's target
        // station inside this lock and construct the `CoreEffect`
        // here so the stamp matches the slot we're about to enqueue
        // against. `target_station_for(kind, flight)` returns the
        // segment+station the effect targets; the bucket key is that
        // segment by construction (substrate_per_segment was keyed
        // by the per-kind target segment in `collect_flight_events`).
        for (seg_id, events) in substrate_per_segment {
            if let Some(seg_arc) = core.segment_arc(seg_id) {
                let mut seg = seg_arc.lock().expect("segment lock poisoned");
                let port_state = seg.port_state_mut();
                for (tick, kind, flight_idx) in events {
                    let flight = &outputs.flights[flight_idx];
                    let (target_seg, target_station) = target_station_for(kind, flight);
                    debug_assert_eq!(
                        target_seg, seg_id,
                        "enqueue routing mismatch: kind {:?} targets {:?}, bucket {:?}",
                        kind, target_seg, seg_id
                    );
                    let station_generation = port_state
                        .slot_banks()
                        .generation(target_station.idx())
                        .unwrap_or_else(|| {
                            // Fail-soft: unreachable (pre-pass
                            // validated this target live); release-safe.
                            // A ZERO stamp is skipped by the apply-side
                            // `is_valid` gate on a dead slot anyway.
                            debug_assert!(
                                false,
                                "target station idx {} OOB at enqueue time \
                                 (pre-pass should have rejected)",
                                target_station.idx()
                            );
                            SlotBankGeneration::ZERO
                        });
                    port_state.enqueue_effect(
                        tick,
                        EnqueuedEffect {
                            correlation: flight.request_id,
                            effect: core_effect_for(kind, flight, station_generation),
                        },
                    );
                }
            }
        }

        // Spatial scheduler events — one spatial lock per unique
        // segment (the owner side). The render-registry upsert happens
        // inside `collect_flight_events`, interleaved
        // with collection in flight order.
        for (seg_id, events) in spatial_per_segment {
            if let Some(spatial_mut) = self.segment_spatial.get(&seg_id) {
                let mut spatial = spatial_mut.lock().expect("spatial lock poisoned");
                for (tick, event) in events {
                    // DeliveryCleanup commits extend the
                    // demander's pending deadline to delivery + slack
                    // (self-filters on event kind; this loop holds the
                    // demander's spatial lock for cleanup events by
                    // construction). Same call on the client per-flight
                    // path — lockstep-symmetric.
                    spatial.note_delivery_cleanup_enqueued(tick, &event);
                    spatial.enqueue_scheduler_event(tick, event);
                }
            }
        }

        // Cancellation routing on the server's own segments: queue
        // each self-contained [`CancelOp`] for application at its
        // stamped `apply_at_tick` (including the rejection
        // cancels composed above). The demander's segment + the
        // emission-composed flight ref are carried in the op.
        for &cancel in &outputs.demand_expirations {
            self.queue_cancel(cancel);
        }

        // ===== Accepted-set filtering: retain
        // only accepted flights — `last_outputs` and therefore the wire
        // fan-out carry exactly the enqueued set, so clients never
        // receive rejected or suppressed flights (batch symmetry by
        // construction). Runs LAST: Pass 2's substrate buckets index
        // `outputs.flights` by position, so the retain must not run
        // before those buckets are consumed. The returned triples (in
        // original flight order, suppressed included) drive the
        // caller's `retire_rejected_flight` network-row reconciliation.
        let retired: Vec<(DroneNetworkId, FlightId, RequestId)> = outputs
            .flights
            .iter()
            .filter(|f| rejected_flights.contains(&f.request_id))
            .map(|f| (f.network_id, f.flight_id, f.request_id))
            .collect();
        outputs
            .flights
            .retain(|f| !rejected_flights.contains(&f.request_id));
        retired
    }

    /// Helper for [`Self::enqueue_outputs`] — accumulates one flight's
    /// substrate + spatial scheduler events into the per-segment
    /// buckets and upserts the active-flight render registry.
    ///
    /// Substrate events are bucketed in flight order, spatial events
    /// in dispatch-then-return order on the owner segment, with the
    /// render-registry upsert interleaved per flight.
    ///
    /// Substrate buckets carry
    /// `(tick, kind, usize)` index triples (the `usize` indexes
    /// `outputs.flights`) — `CoreEffect` construction
    /// (and therefore `station_generation` capture) is deferred to
    /// the per-segment lock loop in [`Self::enqueue_outputs`] so the
    /// generation read happens inside the lock that owns the target
    /// station's `SlotBankArrays`.
    ///
    /// Spatial Dispatch + Return events stamp
    /// `owner_station_generation` captured by the Pass-1 reserve lock
    /// in [`Self::enqueue_outputs`] (and threaded here). Reading the
    /// generation inside this helper would require an extra lock
    /// acquisition on `flight.src.segment` and would race with any
    /// intervening structural mutation.
    fn collect_flight_events(
        &mut self,
        flight: &FlightInfo,
        flight_idx: usize,
        owner_station_generation: SlotBankGeneration,
        substrate_per_segment: &mut BTreeMap<SegmentId, Vec<(Ticks, EffectKind, usize)>>,
        spatial_per_segment: &mut BTreeMap<SegmentId, Vec<(Ticks, SchedulerApplyEvent)>>,
    ) {
        // Direction selects which endpoint is supplier vs demander, and the
        // pickup + delivery ticks. MUST match `enqueue_flight_events` exactly
        // (the client wire-ingress path) or server and mirror diverge: PUSH
        // picks up at home (`dispatch_tick`) and delivers at the far demander
        // (`dst_arrival_tick`); PULL picks up at the far supplier on arrival
        // (`dst_arrival_tick`, distance-based pickup) and delivers back
        // home (`return_tick`).
        let (supplier_seg, demander_seg, pickup_tick, delivery_tick) = match flight.direction {
            FlightDirection::Push => (
                flight.src.segment,
                flight.dst.segment,
                flight.dispatch_tick,
                flight.dst_arrival_tick,
            ),
            FlightDirection::Pull => (
                flight.dst.segment,
                flight.src.segment,
                flight.dst_arrival_tick,
                flight.return_tick,
            ),
        };

        // Substrate effects — same per-flight order as
        // `enqueue_flight_events`: EnergyWithdraw on src,
        // Withdraw on supplier, Deposit on demander. The bucket key
        // == the per-kind target segment (which `target_station_for`
        // re-derives at lock time as a self-check). The drain is
        // bucketed only for a POWERED flight (Pass 1 stamped a
        // committed drain target) — an unpowered trip enqueues no
        // drain, mirroring `enqueue_flight_events`.
        if !flight.power_source.is_none() {
            substrate_per_segment
                .entry(flight.src.segment)
                .or_default()
                .push((flight.dispatch_tick, EffectKind::EnergyWithdraw, flight_idx));
        }
        substrate_per_segment
            .entry(supplier_seg)
            .or_default()
            .push((pickup_tick, EffectKind::Withdraw, flight_idx));
        substrate_per_segment
            .entry(demander_seg)
            .or_default()
            .push((delivery_tick, EffectKind::Deposit, flight_idx));

        // Spatial scheduler events — Dispatch + Return on owner
        // (= flight.src).
        let owner = PortId {
            bank: flight.src.local,
            slot: SlotId(0),
        };
        let owner_bucket = spatial_per_segment.entry(flight.src.segment).or_default();
        owner_bucket.push((
            flight.dispatch_tick,
            SchedulerApplyEvent {
                correlation: flight.request_id,
                kind: SchedulerEventKind::Dispatch {
                    owner,
                    station_generation: owner_station_generation,
                    mode: flight.transport_mode,
                },
            },
        ));
        owner_bucket.push((
            flight.return_tick,
            return_scheduler_event(
                flight.request_id,
                flight.src.local,
                flight.transport_mode,
                owner_station_generation,
            ),
        ));

        // `DeliveryCleanup` on the demander
        // segment at delivery tick (mirrors `enqueue_flight_events`).
        // The shared `compose_delivery_cleanup` helper keeps the two
        // ingress paths in lockstep — same per-direction routing as
        // `core_effect_for(Deposit, flight)`.
        let (demander_seg, delivery_tick_for_cleanup, cleanup_event) =
            compose_delivery_cleanup(flight);
        spatial_per_segment
            .entry(demander_seg)
            .or_default()
            .push((delivery_tick_for_cleanup, cleanup_event));

        // Render registry — upserted per flight, in flight order.
        self.upsert_active_flight(*flight);
    }

    /// Capacity-bookkeeping + buffer swap, at its
    /// post-core, post-demand-gen position because it reads
    /// `get_outgoing_capacity()` (written by this tick's demand-gen /
    /// capacity-broadcast) and `swap_buffers()` must publish *after*
    /// those writes so the next tick's `collect` observes them — the
    /// data dependency that pins this half here while the enqueue half
    /// ([`Self::enqueue_outputs`]) runs pre-core. Reads
    /// `core.current_tick() == N` pre-increment.
    pub fn sync_capacity_and_swap(&mut self, core: &Universe) {
        let _span = info_span!("sync_phase").entered();

        // Capacity-broadcast bookkeeping: pull outgoing_capacity from
        // each segment, distribute back into each segment's supplier
        // cache for the next scheduling cycle, and swap drone-queue
        // buffers. `drone_queues` lives on `SpatialSim.segment_spatial`;
        // only the spatial
        // `Mutex` is touched (no segment lock).
        //
        // The GATHER stays SEQUENTIAL in exact `all_segments_with_ids()`
        // order (same order as `collect`): the concatenated batch
        // order is scheduler input — same-key `apply_updates`
        // duplicates resolve by position — do NOT
        // perturb. The post-gen broadcast above has fully completed
        // (broadcast-barrier return), so every segment's demand-gen /
        // rebroadcast output is visible here.
        let mut all_capacity_updates: Vec<crate::messages::CapacityUpdate> = Vec::new();
        for (seg_id, _segment_arc) in core.all_segments_with_ids() {
            all_capacity_updates.extend(
                self.segment_spatial
                    .get(&seg_id)
                    .expect("segment_spatial entry missing")
                    .lock()
                    .expect("spatial lock poisoned")
                    .drone_queues_mut()
                    .get_outgoing_capacity(),
            );
        }

        // Capacity carrier: a client MIRROR appends the wire-carried capacity
        // it cannot regenerate locally (the supplier segment is unheld) to the
        // gather batch — `local ⧺ wire` — so the partitioned scatter below
        // routes those updates into the demander's network sub-cache. Wire
        // updates BYPASS the IPC buffers (`outgoing/pending_capacity`): those
        // stay segment-sourced on both peers (the byte-exact bar). The §10.2c
        // ordering argument holds — every key originates on one source
        // segment, so any subsequence-preserving concat yields the identical
        // per-key merge. The SERVER has no wire input (`pending_wire_capacity`
        // is always empty) and instead STASHES the local gather for the
        // per-client carrier emit ([`Self::take_capacity_updates`]).
        if self.is_client_mirror {
            all_capacity_updates.append(&mut self.pending_wire_capacity);
        } else {
            self.last_capacity_updates = all_capacity_updates.clone();
        }

        // The SCATTER half (per-segment `apply_updates` +
        // `swap_buffers`) is a second parallel segment visit:
        // each segment consumes the SAME shared update batch in the
        // same within-batch order, so per-segment results are
        // independent of cross-segment scheduling. The seam
        // (`for_each_segment_parallel`) owns the wave's
        // segment→worker partition — cache affinity by construction,
        // no addon-side binning. The visited segment mutex is IGNORED
        // here: the scatter touches only the spatial-sibling state.
        // The two per-segment halves (drain `outgoing_capacity` in the
        // gather, then `apply_updates` + `swap_buffers` here) keep
        // their exact order.
        let segment_spatial = &self.segment_spatial;
        let all_capacity_updates = &all_capacity_updates;
        core.for_each_segment_parallel(&|seg_id, _segment| {
            let mut spatial = segment_spatial
                .get(&seg_id)
                .expect("segment_spatial entry missing")
                .lock()
                .expect("spatial lock poisoned");
            // The per-segment supplier cache is partitioned by
            // network. Compute the networks with a live member station here
            // (non-NONE `station_index` rows — no core lock needed), PRUNE the
            // sub-caches whose last member left, then route each update into
            // its network's sub-cache (dropping non-member networks). Pruning
            // here in the post_core scatter is byte-exact with the end-of-tick
            // per-world hash: both peers run this identical scatter, and a
            // station removed in this tick's pre_core mutation is already
            // excluded from `members`. Routing one update at a time is a
            // stable partition — each network's updates apply in batch
            // (source-segment) order, preserving the per-key merge.
            let members = spatial.station_index().member_networks();
            let queues = spatial.drone_queues_mut();
            queues
                .supplier_caches_mut()
                .retain(|net, _| members.contains(net));
            for update in all_capacity_updates {
                if members.contains(&update.network_id) {
                    queues
                        .supplier_cache_mut(update.network_id)
                        .apply_updates(std::slice::from_ref(update));
                }
            }
            queues.swap_buffers();
        });
    }
}

// =============================================================================
// Spatial snapshot / save
// =============================================================================

impl SpatialSim {
    /// Spatial-tier sibling of `Universe::snapshot`.
    /// Extracts the drone/spatial serialized surface into a
    /// [`SpatialSnapshot`](crate::spatial_snapshot::SpatialSnapshot).
    /// Paired with `core.snapshot()` in the save blob (`SaveBlob`) and
    /// in the combined [`Self::state_hash`].
    pub fn spatial_snapshot(&self, core: &Universe) -> crate::spatial_snapshot::SpatialSnapshot {
        assert!(
            self.pending_drone_demand_expirations.is_empty() && core.structural_log_is_empty(),
            "SpatialSim::spatial_snapshot called mid-tick — mutation apply \
             populated the drone-cleanup buffer / structural log but \
             `tick()` has not yet drained + consumed it \
             (see `Universe::snapshot`'s guard for the full \
             rationale). Snapshots are only valid between ticks; call \
             `tick()` before snapshotting."
        );
        assert!(
            !self.scheduler_job_in_flight,
            "SpatialSim::spatial_snapshot called with a scheduler job in flight — the \
             scheduler worker owns DroneNetwork state from the pre_core hand-off to the \
             post_core barrier; locking the networks here would race the worker and \
             hash the transient enqueue-tick clock. Snapshots are only valid between \
             ticks."
        );

        let drone_networks: Vec<_> = self
            .drone_networks
            .iter()
            .map(|(id, arc)| {
                let net = arc.lock().expect("drone network lock poisoned").clone();
                (id, net)
            })
            .collect();

        // Built with the **same `core.segment_ids()` iterator** as
        // `Universe::snapshot()`'s `segments` ⇒ identical world-major /
        // ascending-`SegmentId`-within-world order, so the two sides
        // of the save blob stay consistently ordered.
        let segment_spatial: Vec<_> = core
            .segment_ids()
            .map(|id| (id, self.segment_spatial_clone_or_seeded(id)))
            .collect();

        crate::spatial_snapshot::SpatialSnapshot {
            drone_networks,
            drone_network_generations: self.drone_network_generations.clone(),
            transport_cost_registry: self.transport_cost_registry.clone(),
            drone_pipeline_delay: self.drone_pipeline_delay,
            pending_demand_expired_applies: self.pending_demand_expired_applies.clone(),
            segment_spatial,
            // The decided-but-not-yet-enqueued outputs — the
            // worker is always joined before `tick()` returns, so a
            // between-tick snapshot never has an in-flight job; the
            // field is the complete pipeline state.
            pending_scheduler_outputs: self.pending_outputs.clone(),
            construction: self.construction.clone(),
            // The in-flight registry — captured exactly as
            // `spatial_universe_context` captures `active_flights_projection`.
            // It rides the SAVE but is dropped from `state_hash` (see
            // `SpatialSnapshot::into_hashable`), so hashing stays unchanged.
            active_flights: self.active_flights.values().cloned().collect(),
        }
    }

    /// Spatial-tier sibling of `Universe::universe_context_snapshot`.
    /// The bare extractor: leaves
    /// `assigned_worlds` empty (per-recipient subscription is
    /// server-state, not universe-state) and fills
    /// `active_flights_projection` with the full `active_flights`
    /// registry. Per-client filtering happens at the server boundary.
    pub fn spatial_universe_context(
        &self,
        core: &Universe,
    ) -> crate::spatial_snapshot::SpatialUniverseContext {
        assert!(
            self.pending_drone_demand_expirations.is_empty() && core.structural_log_is_empty(),
            "SpatialSim::spatial_universe_context called mid-tick — mutation \
             apply populated the drone-cleanup buffer / structural log but \
             `tick()` has not yet drained + consumed it \
             (see `Universe::snapshot`'s guard for the full \
             rationale). Snapshots are only valid between ticks; call `tick()` \
             before snapshotting."
        );
        assert!(
            !self.scheduler_job_in_flight,
            "SpatialSim::spatial_universe_context called with a scheduler job in \
             flight — the scheduler worker owns DroneNetwork state from the pre_core \
             hand-off to the post_core barrier; locking the networks here would race \
             the worker and project the transient enqueue-tick clock. Snapshots are \
             only valid between ticks."
        );

        let drone_networks: Vec<(DroneNetworkId, DroneNetwork)> = self
            .drone_networks
            .iter()
            .map(|(id, arc)| (id, arc.lock().expect("drone network lock poisoned").clone()))
            .collect();

        let active_flights_projection: Vec<ActiveFlight> =
            self.active_flights.values().cloned().collect();

        crate::spatial_snapshot::SpatialUniverseContext {
            last_drone_apply_tick: core.current_tick(),
            transport_cost_registry: self.transport_cost_registry.clone(),
            drone_networks,
            drone_network_generations: self.drone_network_generations.clone(),
            drone_pipeline_delay: self.drone_pipeline_delay,
            pending_demand_expired_applies: self.pending_demand_expired_applies.clone(),
            active_flights_projection,
            assigned_worlds: Vec::new(),
            construction: self.construction.clone(),
        }
    }

    /// Spatial-tier sibling of `Universe::apply_universe_context`.
    /// REPLACE-applies the drone/spatial
    /// universe-tier half from a `SpatialUniverseContext`.
    ///
    /// `spatial.assigned_worlds` and `spatial.last_drone_apply_tick`
    /// are **client-only** concerns; this method does not touch them.
    pub fn apply_spatial_universe_context(
        &mut self,
        spatial: crate::spatial_snapshot::SpatialUniverseContext,
    ) {
        self.transport_cost_registry = spatial.transport_cost_registry;
        // Shared `1..=MAX_DRONE_PIPELINE_DELAY` clamp at every ingress
        // (matches `Self::apply_spatial_snapshot` and the
        // `Self::with_pipeline_delay` construction clamp).
        self.drone_pipeline_delay =
            crate::policy::clamp_drone_pipeline_delay(spatial.drone_pipeline_delay);
        self.pending_demand_expired_applies = spatial.pending_demand_expired_applies;
        // `pending_drone_demand_expirations` is a single-tick transient
        // and is never carried on `SpatialUniverseContext`. The local
        // field remains empty after rehydrate (the snapshot-capture
        // invariant on the server guarantees it was empty at emit time
        // too).
        self.pending_drone_demand_expirations.clear();

        // Drone networks: byte-for-byte rehydrate (mirrors
        // `apply_spatial_snapshot`). Rebuilds the `network_config_ids`
        // cache from each network's `transport_cost_config_id()` rather
        // than carrying it on the wire (see the field-level rustdoc on
        // `SpatialUniverseContext::drone_networks` for the rationale).
        //
        // **Free-list-faithful install.** Rebuild into a FRESH
        // `DenseMap` (never in-place `clear()` + `insert()`): `clear()` empties
        // the free list while keeping capacity, and a below-capacity `insert()`
        // only removes free-list entries, so an in-place rebuild after a
        // `RemoveDroneNetwork` of a MIDDLE slot would leave the mirror with no
        // interior hole (`peek_next_index` = stale length) while the server kept
        // its freed slot — the next `AddDroneNetwork` would then mint DIFFERENT
        // ids on the two peers (networks are in no state hash, so nothing
        // cross-checks them and the desync is silent). A fresh map's
        // insert-past-end gap-fills interior holes into the free list. The
        // authoritative `drone_network_generations` length then drives
        // `grow_capacity_to`, reconstructing any TRAILING
        // holes (a remove of the highest slot leaves no occupied entry to imply
        // them) so `capacity == sidecar.len()` — the invariant
        // `DroneNetAlloc::allocate` asserts on the first post-install add.
        let mut drone_networks = factory_core::utils::dense_map::DenseMap::new();
        let mut network_config_ids = factory_core::utils::dense_map::DenseMap::new();
        let mut drone_network_generations = spatial.drone_network_generations;
        for (id, network) in spatial.drone_networks {
            network_config_ids.insert(id, network.transport_cost_config_id());
            drone_networks.insert(id, Arc::new(Mutex::new(network)));
            grow_generations_to_fit(&mut drone_network_generations, id.idx());
        }
        drone_networks.grow_capacity_to(drone_network_generations.len());
        self.drone_networks = drone_networks;
        self.network_config_ids = network_config_ids;
        self.drone_network_generations = drone_network_generations;

        // Replace the registry so the post-resync renderer has every flight
        // the server believed was in flight at snapshot time. The cancellation
        // apply path tolerates a missing entry (see `apply_demand_expired`), so
        // a partial projection from a per-client filter is safe. Shared install
        // seam with `apply_spatial_snapshot`.
        self.install_active_flights(spatial.active_flights_projection);

        // REPLACE-apply the cross-segment construction state:
        // a resyncing / late-joining client rehydrates the full build
        // queue + depot (disconnect-safety). The server-only power ledger
        // rebuilds from the durable flights (Σ Outbound stamps).
        self.construction = spatial.construction;
        self.rebuild_construction_power_ledger();
        // The universe context carries no per-segment ghost coords (they ride
        // the per-world bundles that follow in the resync stream), so the
        // construction-flight render registry can't rebuild `dest`
        // here — clear the stale entries + bump; each per-world
        // `apply_spatial_world_bundle` repopulates from its installed ghosts.
        self.active_construction_flights.clear();
        self.bump_construction_render_generation();
        // The logistics trip-energy ledger rebuilds the same way — from
        // the stamped `DroneNetwork` flight rows just installed, never
        // the live `power_source` link.
        self.rebuild_power_drain_ledger();
    }

    /// Spatial-tier sibling of `Universe::apply_world_snapshot`.
    /// Applies the per-world drone/spatial
    /// half from a `SpatialWorldBundle`: the `active_flights`
    /// evict-then-upsert and the per-segment `SegmentSpatialState`
    /// install.
    ///
    /// **Must be called after** `Universe::apply_world_snapshot` for the
    /// same `world_id`, passing the `existing_segments` that method
    /// returned: the flight-evict membership set is `existing_segments`
    /// ∪ the post-apply `segment_to_world` entries for `world_id`, and
    /// `apply_world_snapshot` is what populates the latter.
    ///
    /// The bundle's `pending_demand_expired_applies_touching_world` is
    /// **not** consumed here — the client forwards each self-contained
    /// `CancelOp` to [`Self::queue_cancel`].
    ///
    /// `construction_build_queue` / `construction_depot` /
    /// `construction_flights` are this world's bucket of the construction
    /// subsystem, applied as a per-world REPLACE so a
    /// subscribe-driven resync (which skips `SpatialUniverseContext`)
    /// rehydrates the world's queue + depot + in-flight construction flights.
    // The args mirror the destructured `SpatialWorldBundle` per-world
    // fields (active-flights + segment-spatial + the construction
    // bucket) one-for-one; grouping them would diverge from that 1:1
    // shape without aiding the caller.
    #[allow(clippy::too_many_arguments)]
    pub fn apply_spatial_world_bundle(
        &mut self,
        core: &Universe,
        world_id: WorldId,
        existing_segments: &[SegmentId],
        active_flights_touching_world: Vec<ActiveFlight>,
        segment_spatial_touching_world: Vec<(SegmentId, SegmentSpatialState)>,
        construction_build_queue: Vec<GhostId>,
        construction_depot: Option<ConstructionDepot>,
        construction_flights: ConstructionFlightArrays,
        construction_build_time: Ticks,
        construction_transport_cost: Option<TransportCostConfig>,
    ) {
        // Drop the old segments' scheduler-facing spatial entries in
        // lockstep with the `world.segments.clear()` that
        // `apply_world_snapshot` performed.
        for seg_id in existing_segments {
            self.segment_spatial.remove(seg_id);
        }

        // Install the bundle's per-segment scheduler-facing spatial
        // state in lockstep with the segments `apply_world_snapshot`
        // installed (the bundle's `segment_spatial_touching_world`
        // sibling is built in
        // the same ascending-`SegmentId`/`world_id` order — see
        // `SpatialSim::segment_spatial_touching_world`).
        for (id, sp) in segment_spatial_touching_world {
            self.segment_spatial.insert(id, Mutex::new(sp));
        }

        // Evict pre-existing flight entries touching this world
        // before upsert. Without this, flights that ended /
        // cancelled on the server between snapshot windows persist
        // as ghost entries (renderer iterates `active_flights` and
        // draws drones that no longer exist server-side). Other
        // worlds' projections are intentionally preserved — this
        // apply is per-world, and full-resync uses
        // `apply_spatial_universe_context` which `clear()`s the
        // registry.
        //
        // Test membership against the union of (old segments removed
        // from this world) and (new segments installed by the
        // bundle). Old segments are gone from `segment_to_world` by
        // now (dropped in `apply_world_snapshot`), so we use the
        // explicit `existing_segments` set it returned.
        let mut world_segments: std::collections::BTreeSet<SegmentId> =
            existing_segments.iter().copied().collect();
        // The new segment IDs were inserted into `segment_to_world`
        // by `apply_world_snapshot` pointing to `world_id`; collect
        // them back out for membership testing.
        for (&seg_id, &assigned) in core.segment_to_world() {
            if assigned == world_id {
                world_segments.insert(seg_id);
            }
        }
        self.active_flights.retain(|_, af| {
            !world_segments.contains(&af.flight.src.segment)
                && !world_segments.contains(&af.flight.dst.segment)
        });
        for entry in active_flights_touching_world {
            self.active_flights.insert(entry.flight.request_id, entry);
        }
        // Per-world evict-then-upsert REPLACE — rebuild the render projection.
        self.bump_flights_render_generation();

        // Per-world REPLACE of this world's construction subsystem bucket,
        // in lockstep with the segment/flight installs above. (The bundle
        // apply is a client-mirror path, so no ledger rebuild is needed —
        // and `rebuild_construction_power_ledger` is a mirror no-op anyway.)
        self.construction.install_world_bundle(
            world_id,
            construction_build_queue,
            construction_depot,
            construction_flights,
            construction_build_time,
            construction_transport_cost,
        );
        // Rebuild this world's construction-flight render registry
        // from the just-installed flights + ghost coords (best-effort: a
        // return-leg flight whose ghost row is already torn down is skipped),
        // and bump each installed segment's ghost render cursor so the client
        // republishes that segment's ghost projection bucket. The ghost gen is
        // monotonic on the persistent `SpatialSim`, so the post-install bump is
        // always `>` the client's last-published cursor (no reset collision).
        self.rebuild_construction_flight_render_for_world(world_id);
        for (&seg, &assigned) in core.segment_to_world() {
            if assigned == world_id {
                self.bump_ghost_render_generation(seg);
            }
        }
    }

    /// Spatial-tier sibling of `Universe::from_snapshot`.
    /// REPLACE-applies the drone/spatial state from a
    /// [`SpatialSnapshot`](crate::spatial_snapshot::SpatialSnapshot)
    /// onto a freshly-`new()` driver: the
    /// `network_config_ids` rebuild from
    /// [`DroneNetwork::transport_cost_config_id`], the shared
    /// `clamp_drone_pipeline_delay` ingress clamp, and the `segment_spatial`
    /// rebuild.
    pub fn apply_spatial_snapshot(&mut self, spatial: crate::spatial_snapshot::SpatialSnapshot) {
        let mut drone_networks = factory_core::utils::dense_map::DenseMap::new();
        let mut network_config_ids = factory_core::utils::dense_map::DenseMap::new();
        let mut drone_network_generations = spatial.drone_network_generations;
        for (id, network) in spatial.drone_networks {
            network_config_ids.insert(id, network.transport_cost_config_id());
            drone_networks.insert(id, Arc::new(Mutex::new(network)));
            grow_generations_to_fit(&mut drone_network_generations, id.idx());
        }
        // Normalize capacity to the authoritative sidecar length so a restore
        // after a `RemoveDroneNetwork` of the highest slot reconstructs the
        // TRAILING freed hole the fresh rebuild (shrunk to max-occupied+1)
        // would otherwise drop — otherwise the first post-restore add trips the
        // `DroneNetAlloc` sidecar==capacity debug-assert and mints a different
        // id than a non-restored peer.
        drone_networks.grow_capacity_to(drone_network_generations.len());
        self.drone_networks = drone_networks;
        self.network_config_ids = network_config_ids;
        self.drone_network_generations = drone_network_generations;
        self.transport_cost_registry = spatial.transport_cost_registry;
        self.drone_pipeline_delay =
            crate::policy::clamp_drone_pipeline_delay(spatial.drone_pipeline_delay);
        self.pending_demand_expired_applies = spatial.pending_demand_expired_applies;
        // Resume the one-tick-deep pipeline exactly where the
        // saved server stopped — the restored outputs are enqueued by
        // the next tick's `pre_core`. Always
        // `None` in mirror-bound snapshots (mirrors never schedule).
        self.pending_outputs = spatial.pending_scheduler_outputs;

        // Rebuild `SpatialSim.segment_spatial` from the sibling Vec,
        // keyed back into the per-segment
        // `BTreeMap`. Iteration here is by-id install order only — the
        // IPC always reaches entries by explicit `SegmentId`, never via
        // incidental `segment_spatial` traversal.
        let mut segment_spatial = BTreeMap::new();
        for (id, sp) in spatial.segment_spatial {
            segment_spatial.insert(id, Mutex::new(sp));
        }
        self.segment_spatial = segment_spatial;

        // Restore the in-flight registry so a server resumed mid-flight keeps
        // its bounce-react demander lookup — shared install seam with
        // `apply_spatial_universe_context`.
        self.install_active_flights(spatial.active_flights);

        // REPLACE-apply the cross-segment construction state. The
        // server-only power ledgers rebuild from the durable flights
        // (construction: Σ Outbound stamps; logistics: the stamped
        // flight rows).
        self.construction = spatial.construction;
        self.rebuild_construction_power_ledger();
        self.rebuild_power_drain_ledger();
    }

    /// Returns a 64-bit hash of the canonical universe + spatial state.
    ///
    /// Thin wrapper over the composition-level composite fold
    /// ([`factory_composition::state_hash`](crate::composition::state_hash)),
    /// which mixes the core snapshot hash with this addon's own
    /// [`AddonSave::state_hash`](crate::composition::AddonSave::state_hash)
    /// (the spatial-only hash) keyed by the spatial
    /// [`AddonTag`](factory_addon_types::AddonTag). Correct
    /// by construction — anything excluded from `UniverseSnapshot` **and**
    /// `SpatialSnapshot` is correctly excluded from the hash.
    ///
    /// Intended for determinism tests and lockstep desync detection.
    /// *Canonical-but-slow*: allocates the serialized core buffer on
    /// every call.
    pub fn state_hash(&self, core: &Universe) -> u64 {
        crate::composition::state_hash(core, self)
    }

    /// Returns a 64-bit hash of the per-world spatial-side state for
    /// `world_id`, or `None` if no world with `id` exists.
    ///
    /// Production per-world desync detection
    /// uses `ServerTick.world_checksums` (core-only, via
    /// `Universe::world_state_hash` → `World::state_hash`). That hash
    /// does NOT cover spatial-owned state — so drone-count divergence
    /// between server and client would silently escape the checksum
    /// loop. This method is the spatial sibling, emitted on
    /// `SpatialTick.spatial_world_checksums` at the same
    /// `CHECKSUM_INTERVAL_TICKS` cadence and compared client-side in
    /// `handle_tick_post_sync_phase_inner`.
    ///
    /// Recipe mirrors [`Self::state_hash`] / [`factory_core::world::
    /// World::state_hash`]: builds one canonical per-world repr (the
    /// ascending-`SegmentId` `Vec<(SegmentId, SegmentSpatialState)>`
    /// paired with this world's cross-segment construction bucket — the
    /// build queue + drone pool), serializes once via rkyv,
    /// hashes with xxh3. For a world that exists but has zero owned
    /// segments / no construction state, the empty repr serializes to a
    /// stable byte pattern → stable hash (both sides agree, no false
    /// desync).
    ///
    /// **Seed-missing:** a segment whose per-segment
    /// `segment_spatial` entry doesn't exist yet — added through a bare
    /// core-only [`Universe::add_segment`] and not yet picked up by the
    /// next tick's `reconcile_segment_spatial` — is hashed as a **seeded
    /// default**, exactly as the snapshot/resync extractors
    /// ([`Self::spatial_snapshot`] / [`Self::segment_spatial_touching_world`])
    /// ship it (both seed via `segment_spatial_clone_or_seeded`). The
    /// per-world checksum the server emits and the per-world state a fresh
    /// client rebuilds from that snapshot must cover the same segments, or a
    /// client that joins inside that one-tick window would see a spurious
    /// desync. The paired [`Self::add_segment`] seeds eagerly, so the normal
    /// flow never hits the missing-entry edge.
    ///
    /// *Canonical-but-slow*: allocates the per-world repr + the full
    /// serialized buffer on every call. At `CHECKSUM_INTERVAL_TICKS`
    /// (= 32) cadence at 32 TPS this fires ~1× per world per second
    /// of wall-clock — same shape as the existing
    /// `World::state_hash`.
    pub fn world_state_hash(&self, core: &Universe, world_id: WorldId) -> Option<u64> {
        // Existence check + per-world segment-id iterator in one
        // O(1) `DenseMap` lookup via the WorldRef view — deliberately
        // NOT `core.worlds().any(...)` (O(W)) for existence plus
        // `self.segment_spatial.iter().filter(...)`
        // (O(total_segments)) per call: that shape is O(W·total_segments)
        // per
        // checksum tick, and multi-world deployments pay it W times
        // (once per world checksum), blowing up to O(W²·S). The
        // `WorldRef::segments()` iterator returns only this world's
        // segment IDs in canonical ascending order — O(S_w · log N) per
        // call (N = total universe segments; `segment_spatial` is a
        // `BTreeMap`, so the per-segment `get` is O(log N)), no
        // cross-world scan. For N ≤ 10k segments log N ≤ 14 — dominated
        // by the per-segment clone + rkyv serialize.
        let world = core.world(world_id)?;
        // Iterate only this world's segment IDs in canonical ascending
        // SegmentId order (BTreeSet iteration), cloning each per-segment
        // state — or SEEDING a default for a segment whose `segment_spatial`
        // entry doesn't exist yet (a bare core-only `universe.add_segment`
        // not yet reconciled). Seed-missing (NOT skip-missing) is mandatory:
        // it must match the snapshot/resync extractors (`spatial_snapshot`,
        // `segment_spatial_touching_world`), which also seed via
        // `segment_spatial_clone_or_seeded`. The per-world checksum the
        // server ships and the per-world state a fresh client reconstructs
        // from that snapshot have to agree on which segments exist, else a
        // client that joins between a bare add and the next tick's
        // `reconcile_segment_spatial` sees a spurious desync. The
        // resulting Vec is the rkyv repr (one serialize, one hash — mirrors
        // `World::state_hash`'s `WorldHashRepr` pattern).
        let segment_repr: Vec<(SegmentId, SegmentSpatialState)> = world
            .segments()
            .map(|seg_id| (seg_id, self.segment_spatial_clone_or_seeded(seg_id)))
            .collect();
        // Fold the cross-segment construction state for this world:
        // the per-world build queue + depot (pool, power foot, coords) +
        // in-flight construction flights + the config knobs. Per-ghost rows
        // already ride `segment_repr` via `GhostArrays`; these are not
        // per-segment, so they must be bucketed by owning world here for the
        // per-world hash to cover all construction state. Empty for a world
        // with no construction state → stable bytes, both sides agree (the
        // transport-cost term folds the *stored* form — absent ≡ default —
        // matching the normalized storage).
        let construction_repr: (
            Vec<GhostId>,
            Option<ConstructionDepot>,
            ConstructionFlightArrays,
            Ticks,
            Option<TransportCostConfig>,
        ) = (
            self.construction.world_build_queue(world_id).to_vec(),
            self.construction.world_depot(world_id),
            self.construction.world_construction_flights(world_id),
            self.construction.world_build_time(world_id),
            self.construction.world_transport_cost_stored(world_id),
        );
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&(segment_repr, construction_repr))
            .expect("per-world spatial repr rkyv serialization is infallible");
        Some(xxhash_rust::xxh3::xxh3_64(&bytes))
    }

    /// Serializes the paired `(core, self)` into a self-contained,
    /// versioned save blob.
    ///
    /// Thin wrapper over the composition-level composite assembly
    /// ([`factory_composition::to_save_bytes`](crate::composition::to_save_bytes)):
    /// the 8-byte magic [`SAVE_MAGIC`](factory_core::world::SAVE_MAGIC),
    /// a little-endian [`SAVE_VERSION`](factory_core::world::SAVE_VERSION),
    /// and the gzip-compressed rkyv-encoded composite `SaveBlob` whose one
    /// addon section is this addon's
    /// [`SpatialSnapshot`](crate::spatial_snapshot::SpatialSnapshot). The caller owns
    /// the bytes and chooses the transport. This does not touch the
    /// filesystem.
    pub fn to_save_bytes(
        &self,
        core: &Universe,
    ) -> Result<Vec<u8>, factory_core::world::SaveError> {
        crate::composition::to_save_bytes(core, self)
    }

    /// Reconstructs the paired `(Universe, SpatialSim)` from a save
    /// blob previously produced by [`Self::to_save_bytes`].
    ///
    /// Thin wrapper over the composition-level
    /// [`factory_composition::from_save_bytes`](crate::composition::from_save_bytes):
    /// it rejects a wrong magic / mismatched
    /// [`SAVE_VERSION`](factory_core::world::SAVE_VERSION) / non-spatial
    /// section set, loads the spatial section onto a fresh
    /// `SpatialSim::new()`, and returns both halves. The returned universe
    /// uses a single-worker thread pool; reconstruct via
    /// `Universe::new_with_threads` / `Universe::new_with_pool` to restore
    /// parallelism.
    pub fn from_save_bytes(
        bytes: &[u8],
    ) -> Result<(Universe, SpatialSim), factory_core::world::SaveError> {
        let mut spatial = SpatialSim::new();
        let universe = crate::composition::from_save_bytes(bytes, &mut spatial)?;
        Ok((universe, spatial))
    }
}

/// The spatial/drone reference addon's compile-time wire/save tag — the
/// canonical single source of truth both wire ends and the composite-save
/// path agree on (Regime 1). The first (and, with a single addon, only) registered
/// addon. Re-exported at the crate root so `factory-server` /
/// `factory-client` / `factory-host` route addon wire frames by it without
/// each hard-coding the `u16`.
pub const SPATIAL_ADDON_TAG: factory_addon_types::AddonTag = factory_addon_types::AddonTag(0);

/// The drone subsystem's composite-save section.
///
/// `SpatialSim` is the reference [`AddonSave`](crate::composition::AddonSave)
/// — its typed `SaveState` is the
/// [`SpatialSnapshot`](crate::spatial_snapshot::SpatialSnapshot), reusing
/// [`Self::spatial_snapshot`] / [`Self::apply_spatial_snapshot`]. The
/// composition layer assembles this section alongside core's snapshot;
/// the inherent [`Self::to_save_bytes`] / [`Self::from_save_bytes`] /
/// [`Self::state_hash`] are thin wrappers over that generic path.
impl crate::composition::AddonSave for SpatialSim {
    /// The spatial/drone reference addon's section tag (the canonical
    /// [`SPATIAL_ADDON_TAG`]).
    const TAG: factory_addon_types::AddonTag = SPATIAL_ADDON_TAG;

    type SaveState = crate::spatial_snapshot::SpatialSnapshot;

    fn save(&self, core: &Universe) -> Self::SaveState {
        self.spatial_snapshot(core)
    }

    fn load(
        &mut self,
        _core: &Universe,
        state: Self::SaveState,
    ) -> Result<(), factory_addon_types::AddonError> {
        // `apply_spatial_snapshot` is infallible (REPLACE-apply onto a
        // fresh driver), so the load never errors.
        self.apply_spatial_snapshot(state);
        Ok(())
    }

    fn state_hash(&self, core: &Universe) -> u64 {
        // The addon's own canonical hash — the spatial half only. The
        // composite fold (`factory_composition::state_hash`) mixes this
        // with the core snapshot hash.
        //
        // Hash the `SpatialSnapshotHashable` projection, NOT the full snapshot:
        // the `active_flights` registry rides the SAVE but is runtime-only and
        // MUST stay out of every state hash (a server and a client-mirror hold
        // legitimately different registries; folding it in would false-desync).
        // The projection mirrors the pre-snapshot fields 1:1, so this hash
        // is byte-identical to before — the parity `state_traj` goldens hold.
        let bytes =
            rkyv::to_bytes::<rkyv::rancor::Error>(&self.spatial_snapshot(core).into_hashable())
                .expect(
                    "SpatialSnapshotHashable rkyv serialization is infallible for valid worlds",
                );
        xxhash_rust::xxh3::xxh3_64(&bytes)
    }
}

/// The shared scheduled-apply hook (surface 2): the three points
/// where `factory_protocol`'s inbound-apply executor must reach the paired
/// drone driver, expressed in `factory-core` types so the protocol crate no
/// longer names `SpatialSim`. Each body is the *existing* method, reached at
/// the *same* point with the *same* ordering — committed state is unchanged.
impl crate::composition::ScheduledApplyHook for SpatialSim {
    fn is_client_mirror(&self) -> bool {
        SpatialSim::is_client_mirror(self)
    }

    fn commit_segment_batch_scheduled(
        &mut self,
        core: &mut Universe,
        segment: SegmentId,
        batch: SegmentMutationBatch,
    ) -> Option<Result<CommitResult, CommitFailures>> {
        self.commit_segment_batch_paired_scheduled(core, segment, batch)
    }

    fn on_world_removed(
        &mut self,
        core: &mut Universe,
        world: WorldId,
    ) -> Option<factory_core::world::RemovedWorldCache> {
        // Server-only drone cascade BEFORE core drops the world (mirrors
        // the pre-extraction `apply_universe_op` ordering); the mirror's
        // own bookkeeping scrub rides inside `remove_world_cache`.
        if !self.is_client_mirror() {
            self.cascade_drone_state_for_removed_world(core, world);
        }
        self.remove_world_cache(core, world)
    }

    fn on_segment_added(&mut self, _core: &Universe, segment_id: SegmentId) {
        // the `AddWorldSegment` apply arm inserted an empty core
        // segment; seed the paired per-segment `SegmentSpatialState` with
        // the registered id — the same owner-boundary seed every other
        // creation path uses (`add_segment` / `ListenHost::add_segment` /
        // resync install). Runs on both peers via the shared apply body, so
        // the mirror's `segment_spatial` stays in lockstep with the
        // server's; the reconcile net stays defense-in-depth for bare
        // paths.
        self.seed_segment_spatial(segment_id);
    }
}

// =============================================================================
// Station commit + joined station accessors.
// The paired commit bookends `factory-core`'s commit so the
// spatial-owned `SegmentStationSpatialIndex` mirrors station lifecycle;
// the joined accessors compose core's pure half with the spatial-side
// fields.
// =============================================================================

impl SpatialSim {
    /// Canonical commit entry for spatial-using callers (the `Direct`
    /// op-context — see [`Self::commit_segment_batch_paired_scheduled`] for
    /// the scheduled-apply counterpart). Bookends `factory-core`'s commit so
    /// the spatial-owned `SegmentStationSpatialIndex` mirrors station
    /// lifecycle in lockstep with core's `SlotBankArrays`:
    ///
    /// 1. Pre-extract each station add's `(coordinates, network_id,
    ///    local_drones, global_drones)` seed **before** `batch` is
    ///    moved into core's commit.
    /// 2. Drive core's commit via
    ///    [`Universe::commit_segment_batch_paired_internal`] (bypasses
    ///    the bare-commit station-op assertion).
    /// 3. Mirror each successful station add into the spatial
    ///    `station_index`, in core's `SlotBankId`-assignment order.
    /// 4. Drain `core.structural_log` per-commit and consume each
    ///    entry via `Self::consume_structural` (private) —
    ///    per-commit (not per-tick) so the spatial-side
    ///    `port → network_id` join happens before any subsequent
    ///    commit can reuse the slot.
    ///
    /// Returns `None` if `segment` isn't in the universe (mirrors
    /// [`factory_core::world::Universe::commit_segment_batch`]).
    ///
    /// Once a 2nd `Addon` consumer needs structural hooks, generalise to
    /// `Addon::on_commit_pre/post`.
    #[allow(clippy::result_large_err)]
    pub fn commit_segment_batch_paired(
        &mut self,
        core: &mut Universe,
        segment: SegmentId,
        batch: SegmentMutationBatch,
    ) -> Option<Result<CommitResult, CommitFailures>> {
        self.commit_segment_batch_paired_inner(core, segment, batch, false)
    }

    /// Scheduled-apply counterpart of
    /// [`Self::commit_segment_batch_paired`] — drives core's commit under
    /// `ApplyContext::Scheduled` (via
    /// [`Universe::commit_segment_batch_paired_internal_scheduled`]) so
    /// station-slot retypes (item-type / mode) are accepted by the op-gate
    /// rather than rejected. The shared wire executor
    /// `factory_protocol::apply_wire_segment_batch` is the sole production
    /// caller; reconfig integration tests drive it directly.
    ///
    /// Internal: the scheduled-mutation seam, not a casually selectable flag.
    /// Production reconfig ops ride the wire (which always schedules).
    ///
    /// **Remaining forgeable seam (accepted residual).** This is the
    /// last `#[doc(hidden)] pub` entry that selects `ApplyContext::Scheduled`
    /// (the bare `Universe::commit_segment_batch_scheduled` was removed; its
    /// only callers were tests, now rerouted here). A non-forgeable capability
    /// that *only* `apply_wire_segment_batch` could mint is **architecturally
    /// infeasible** at this layer: `factory-protocol` depends on
    /// `factory-drone`, so any token a downstream wire executor can mint
    /// needs a `pub` constructor (forgeable), and `factory-drone` cannot
    /// require a `factory-protocol`-defined token (cycle). True sealing would
    /// require relocating `apply_wire_segment_batch` into `factory-drone` so
    /// the seam + token constructor could go `pub(crate)` — out of proportion
    /// to the threat (the gameplay vector is closed regardless: real
    /// reconfigs ride the wire, which always schedules). Deliberate misuse of
    /// this internal entry is documented, not defended.
    #[doc(hidden)]
    #[allow(clippy::result_large_err)]
    pub fn commit_segment_batch_paired_scheduled(
        &mut self,
        core: &mut Universe,
        segment: SegmentId,
        batch: SegmentMutationBatch,
    ) -> Option<Result<CommitResult, CommitFailures>> {
        self.commit_segment_batch_paired_inner(core, segment, batch, true)
    }

    /// Shared body of [`Self::commit_segment_batch_paired`] (Direct) and
    /// [`Self::commit_segment_batch_paired_scheduled`] (Scheduled). When
    /// `scheduled` is set, core's commit runs under `ApplyContext::Scheduled`
    /// so slot-retype ops apply rather than being rejected by the
    /// op-gate; otherwise `Direct`. Every other step is context-independent.
    #[allow(clippy::result_large_err)]
    fn commit_segment_batch_paired_inner(
        &mut self,
        core: &mut Universe,
        segment: SegmentId,
        batch: SegmentMutationBatch,
        scheduled: bool,
    ) -> Option<Result<CommitResult, CommitFailures>> {
        // Between-tick ingress: the removal path's consume_structural
        // locks DroneNetwork state the scheduler worker owns while a
        // job
        // is in flight — fail fast at the FIRST post-panic touchpoint
        // instead of racing the worker (see the panic-poisoning
        // contract on `Self::tick`).
        assert!(
            !self.scheduler_job_in_flight,
            "commit_segment_batch_paired with a scheduler job in flight — a panic escaped \
             tick() and the pipeline is poisoned; drop the SpatialSim instead of continuing \
             (see SpatialSim::tick's panic contract)"
        );
        // 0. `commit_segment_batch_paired` runs BETWEEN ticks (player
        //    ops / wire apply) — before the tick-start
        //    `reconcile_segment_spatial`. A segment added via a bare
        //    embedder path (`ClientWorldMut::add_segment`,
        //    `DedicatedServer::new` over a pre-populated universe) has
        //    no `segment_spatial` entry yet, so the station mirror in
        //    step 3 would silently skip and lose `coordinates` /
        //    `network_id`. Extend the lazy-reconcile safety net
        //    (`docs/claude/spatial-boundary.md` §7.4) to
        //    the commit entry point so the entry always exists.
        #[cfg(feature = "sanity-check")]
        if !self.segment_spatial.contains_key(&segment)
            && let Some(seg_arc) = core.segment_arc(segment)
        {
            // A missing spatial entry is only sound for a station-EMPTY
            // core segment (lazy-seed an empty `SegmentSpatialState`). A
            // station-bearing one means lockstep broke — the
            // spatial-owned
            // columns cannot be reconstructed.
            let core_station_count = seg_arc
                .lock()
                .expect("segment lock poisoned")
                .port_state()
                .slot_banks()
                .len();
            debug_assert_eq!(
                core_station_count, 0,
                "commit_segment_batch_paired: segment has core stations but no \
                 SegmentSpatialState — spatial lockstep broken",
            );
        }
        self.reconcile_segment_spatial(core);
        // 1a. Per-add seed data keyed by `PendingSlotBankId` — for the
        //     post-commit mirror. The opaque `TransportSeed` (core never
        //     reads it) carries placement (`coordinates`) + the
        //     drone-count config (`local_drones` / `global_drones`) +
        //     `network_id` the add-mirror loop feeds to
        //     `SegmentStationSpatialIndex::add` (which writes the
        //     column-mirror).
        let add_seeds: HashMap<PendingSlotBankId, TransportSeed> =
            batch.slot_bank_specs_by_pending_id().collect();
        // 1b. The `PendingSlotBankId` order matching `added_stations`.
        let add_pending_order: Vec<PendingSlotBankId> =
            batch.slot_bank_pending_ids_in_order().collect();
        // 2. Drive core's commit via the paired-internal entry
        //    (bypasses the bare-commit station-op assertion). The
        //    `port → network_id` join happens spatial-side in
        //    `consume_structural` (step 4 below). `scheduled` selects the
        //    op-context: the scheduled entry accepts slot-retype ops (the
        //    op-gate); the Direct entry rejects them.
        let mut result = if scheduled {
            core.commit_segment_batch_paired_internal_scheduled(segment, batch)
        } else {
            core.commit_segment_batch_paired_internal(segment, batch)
        };
        // 3. Mirror successful station adds into the spatial index, in
        //    core's `SlotBankId`-assignment order (`added_stations` is
        //    indexed by `PendingSlotBankId`, and station adds run before
        //    removals, so reuses precede tail-pushes — each `add` is a
        //    reuse-overwrite or the immediate tail). Then drain the
        //    commit-time port-observable wake channel.
        //
        // `SetStationDroneCount` does not route through this commit —
        // the wire op lives in `factory-drone-protocol` and applies
        // directly via
        // `SpatialSim::apply_station_drone_count_change`; the result
        // flows through from core unchanged.
        if let Some(cr_mut) = result.as_mut().map(|r| match r {
            Ok(cr) => cr,
            Err(cf) => &mut cf.partial_result,
        }) {
            // sanity-check only: read core's post-commit length BEFORE
            // taking the spatial guard (segment-then-spatial lock order;
            // outside `sanity-check` the extra lock is compiled out).
            #[cfg(feature = "sanity-check")]
            let core_len_post = core
                .segment_arc(segment)
                .expect("segment present immediately post-commit")
                .lock()
                .expect("segment lock poisoned")
                .port_state()
                .slot_banks()
                .len();
            if let Some(m) = self.segment_spatial.get(&segment) {
                let mut s = m.lock().expect("spatial lock poisoned");
                for (idx, station) in cr_mut.added_slot_banks.iter().enumerate() {
                    if let Some((sid, _gen)) = station {
                        let pending = add_pending_order[idx];
                        let TransportSeed {
                            coordinates: coords,
                            network_id,
                            local_drones,
                            global_drones,
                        } = add_seeds[&pending];
                        s.station_index_mut().add(
                            *sid,
                            coords,
                            network_id,
                            local_drones,
                            global_drones,
                        );
                        // Register the station's construction-static
                        // coords in its network's registry (if the network
                        // exists now — stations added before their network are
                        // picked up by the network-create backfill). Disjoint
                        // field borrow: `segment_spatial` (held via `s`) vs
                        // `drone_networks`. Between-tick, scheduler parked.
                        if let Some(net_arc) = self.drone_networks.get(network_id) {
                            net_arc
                                .lock()
                                .expect("drone network lock poisoned")
                                .register_station_coords(
                                    SlotBankRef {
                                        segment,
                                        local: *sid,
                                    },
                                    coords,
                                );
                        }
                    }
                }
                // Apply commit-time station wakes
                // onto the spatial-owned `is_awake` after the add-mirror
                // (so any same-batch Pending station's slot exists
                // before its wake fires). The observables ride
                // `CommitResult.port_observables` (return-value field,
                // pushed by `apply_slot_*` helpers in
                // `factory_core::world::mutation`) — no segment lock
                // needed for the drain, only the spatial guard. Bare
                // callers receive the field and ignore it harmlessly.
                // The wake's
                // `wake_trace::record_immediate(WakeKind::Station, idx)`
                // emits in the ambient `wake_trace::current_tick`
                // bucket (no `set_current_tick` happens
                // between core's commit and this synchronous drain).
                for obs in &cr_mut.port_observables {
                    s.station_index_mut().wake(obs.port.port.bank);
                }
                #[cfg(feature = "sanity-check")]
                debug_assert_eq!(
                    s.station_index().len(),
                    core_len_post,
                    "spatial station_index length drifted from core slot_banks",
                );
            }
        }
        // 4. Drain the structural-event log
        //    per-commit, after the add-mirror loop has freshly
        //    seeded `station_index`. `consume_structural` joins
        //    `port → network_id` from the spatial-owned
        //    `station_index` at this synchronous point, so the
        //    lookup hits the just-tombstoned slot's stale-but-correct
        //    value before any subsequent commit can reuse it via
        //    `free_list.pop_first()`.
        //
        //    Invariant: by paired-only station ops (the bare-commit
        //    assertion at `mutation.rs::SegmentMutation::commit`
        //    forbids station removals on bare paths), the drain at
        //    the tail of `commit_segment_batch_paired(S, _)` sees at
        //    most |batch.station_removals| entries, all for segment
        //    S, in FIFO order. Prior paired commits to other segments
        //    drained their own entries at their own tails — there is
        //    no cross-segment accumulation.
        //
        //    `apply_at_tick = current_tick + drone_pipeline_delay`:
        //    `core.current_tick()` is constant across between-tick
        //    mutation application (the trailing `advance_tick` ran at
        //    the end of the previous tick; no
        //    between-tick code mutates `current_tick`).
        // Use the per-commit drain variant so
        // this drain doesn't trip the channel-ownership counter that
        // gates orchestrator-tick-time drains. Per-commit drains
        // happen inside the commit pipeline, not at the orchestrator
        // tick boundary; the contract is about cross-addon ownership
        // of the *tick-time* drain.
        for event in core.drain_structural_log_per_commit() {
            self.consume_structural(core, event);
        }
        // 5. Config-change invalidation: scrub stale supplier
        //    advertisements for slots whose item type / mode changed in
        //    this commit. Read the NORMALIZED result so a failed batch's
        //    already-committed slot ops (`partial_result`) are not
        //    skipped (a failed batch can still have committed earlier
        //    slot ops). Each `(station, slot)` is dropped from every
        //    network cache, every per-segment demand-gen cache, and this
        //    committed segment's carriers; the slot re-advertises under
        //    its new config at the next periodic. Bare callers (no
        //    spatial state) never reach here.
        // Dedup into a `BTreeSet` (deterministic order): a slot hit by both
        // a `SetItemType` and a `SetMode` in one batch appears twice, and
        // each scrub walks every network + segment, so collapsing duplicates
        // avoids a redundant O(networks + segments) pass.
        let slot_config_changes: BTreeSet<(SlotBankId, SlotId)> = result
            .as_ref()
            .map(|r| match r {
                Ok(cr) => cr.slot_config_changes.iter().copied().collect(),
                Err(cf) => cf
                    .partial_result
                    .slot_config_changes
                    .iter()
                    .copied()
                    .collect(),
            })
            .unwrap_or_default();
        for (station_id, slot_id) in slot_config_changes {
            self.scrub_supplier_slot_advertisements(
                SlotBankRef {
                    segment,
                    local: station_id,
                },
                slot_id,
            );
        }
        result
    }

    /// Coordinates of a station, joined across the crate cut.
    /// Validates the station
    /// against `core` first (an out-of-range or tombstoned `SlotBankId`,
    /// or an absent segment, yields `None`),
    /// then reads `coordinates` from the spatial
    /// `station_index` via [`Self::station_info`].
    pub fn station_coords(&self, core: &Universe, station: SlotBankRef) -> Option<GlobalPosition> {
        self.station_info(core, station)
            .map(|info| info.coordinates)
    }

    /// Observed state of a station, joined across the crate cut.
    /// Composes
    /// `Segment::station_info_core_fields` (the core-owned half) with
    /// the spatial-owned `coordinates` / `network_id` and
    /// the spatial-owned `available_*` / `in_flight_*` drone counts.
    /// `None` if the segment/station is absent or
    /// tombstoned.
    pub fn station_info(&self, core: &Universe, station: SlotBankRef) -> Option<StationInfo> {
        // Lock the core segment FIRST (segment-then-spatial order),
        // extract the owned core half, release, then lock spatial.
        let core_fields = core
            .segment_arc(station.segment)?
            .lock()
            .expect("segment lock poisoned")
            .slot_bank_info(station.local)?;
        let spatial = self
            .segment_spatial
            .get(&station.segment)?
            .lock()
            .expect("spatial lock poisoned");
        let idx = spatial.station_index();
        Some(StationInfo {
            coordinates: idx.coordinates(station.local),
            network_id: idx.network_id(station.local),
            config: core_fields.config,
            slots: core_fields.slots,
            available_local_drones: idx
                .available_drones_for_mode(station.local, TransportMode::Local),
            in_flight_local_drones: idx
                .in_flight_drones_for_mode(station.local, TransportMode::Local),
            available_global_drones: idx
                .available_drones_for_mode(station.local, TransportMode::Global),
            in_flight_global_drones: idx
                .in_flight_drones_for_mode(station.local, TransportMode::Global),
        })
    }

    /// Returns `(available, in_flight, total)` drone counts for a
    /// station, joined across the crate cut.
    /// Validates the station against `core` first (an out-of-range or
    /// tombstoned `SlotBankId`, or an absent segment, yields `None`),
    /// then reads
    /// `available` / `in_flight` from the spatial `station_index`.
    pub fn station_drone_counts(
        &self,
        core: &Universe,
        station: SlotBankRef,
        mode: TransportMode,
    ) -> Option<(u16, u16, u16)> {
        // Validate against core's liveness first — `is_valid` gates the
        // tombstoned-slot case (out-of-range or tombstoned station ids
        // yield `None`).
        let core_segment = core.segment_arc(station.segment)?;
        let core_seg = core_segment.lock().expect("segment lock poisoned");
        if !core_seg.port_state().slot_banks().is_valid(station.local) {
            return None;
        }
        drop(core_seg);
        let spatial = self
            .segment_spatial
            .get(&station.segment)?
            .lock()
            .expect("spatial lock poisoned");
        let idx = spatial.station_index();
        let available = idx.available_drones_for_mode(station.local, mode);
        let in_flight = idx.in_flight_drones_for_mode(station.local, mode);
        Some((available, in_flight, available + in_flight))
    }

    /// Apply a drone-count change to a station's spatial-side reservoir.
    /// Called by [`crate::mutation::apply_wire_spatial_segment_batch`]
    /// (the spatial wire pipeline) and any other caller that
    /// needs to mutate the reservoir cross-crate. Encapsulates the
    /// private `station_index_mut` / `set_drone_count` / `wake`
    /// mutators + the cross-crate `Segment::mark_stations_dirty_batch`
    /// cache-update call (the cross-cutting cache infra surface —
    /// closed-core-boundary.md §7).
    ///
    /// Returns a [`DroneError`] on validation failure:
    /// - `StationNotFound` if the segment is absent or the station is
    ///   tombstoned at apply time. A silent `Ok(())` here would let
    ///   the wire pipeline
    ///   record no failure and the client overlay would diverge.
    ///   The typed error lets the wire pipeline surface a
    ///   per-op `SpatialOperationFailureInfo` and lockstep stays sound.
    /// - `DroneCountOverflow` if `Add(c)` would push the total above
    ///   `u16::MAX` (a silent wrap otherwise).
    /// - `InsufficientAvailableDrones` if `Remove(c)` exceeds the
    ///   current available count.
    /// - `PendingDispatchesExceedCount` if the new total would drop
    ///   below `in_flight + pending_dispatches` (otherwise: a
    ///   dispatch-time contract-gate debug_assert trip in the worst
    ///   case, a
    ///   release-build phantom flight in the better case).
    /// - `InFlightDronesExceedCount` (re-raised from `set_drone_count`)
    ///   if `Set(c)` drops below `in_flight`.
    ///
    /// Lock order (segment-then-spatial, mirroring
    /// [`Self::commit_segment_batch_paired`]):
    /// 1. Acquire segment lock briefly to read `is_valid`; drop.
    /// 2. Acquire spatial lock to count pending dispatches, compute
    ///    `new_total`, call `set_drone_count`, `wake`; drop.
    /// 3. Re-acquire segment lock to call `mark_stations_dirty_batch`;
    ///    drop.
    ///
    /// No nested locks at any point.
    pub fn apply_station_drone_count_change(
        &mut self,
        core: &Universe,
        segment: SegmentId,
        sid: SlotBankId,
        mode: TransportMode,
        change: DroneCountChange,
    ) -> Result<(), DroneError> {
        let Some(core_segment_arc) = core.segment_arc(segment) else {
            return Err(DroneError::StationNotFound);
        };
        {
            let core_seg = core_segment_arc.lock().expect("segment lock poisoned");
            if !core_seg.port_state().slot_banks().is_valid(sid) {
                return Err(DroneError::StationNotFound);
            }
        }
        // Phase 1: spatial-side reservoir mutation + wake.
        let Some(m) = self.segment_spatial.get(&segment) else {
            return Err(DroneError::StationNotFound);
        };
        {
            let mut s = m.lock().expect("spatial lock poisoned");
            let available = s.station_index().available_drones_for_mode(sid, mode);
            let in_flight = s.station_index().in_flight_drones_for_mode(sid, mode);
            let pending_dispatches = s.count_pending_dispatches(sid, mode);
            // Chained `checked_add` so a wire-supplied
            // `DroneCountChange::Add(u16::MAX)` returns a typed error
            // rather than silently wrapping (debug builds may panic
            // on `+` overflow; release wraps).
            let new_total = match change {
                DroneCountChange::Set(c) => c,
                DroneCountChange::Add(c) => {
                    let current_total =
                        available
                            .checked_add(in_flight)
                            .ok_or(DroneError::DroneCountOverflow {
                                current_total: u16::MAX,
                                requested: c,
                            })?;
                    current_total
                        .checked_add(c)
                        .ok_or(DroneError::DroneCountOverflow {
                            current_total,
                            requested: c,
                        })?
                }
                DroneCountChange::Remove(c) if c > available => {
                    return Err(DroneError::InsufficientAvailableDrones {
                        available,
                        requested: c,
                    });
                }
                DroneCountChange::Remove(c) => available + in_flight - c,
            };
            // Floor at in_flight + pending_dispatches so a player
            // Remove/Set in the [T_decide, dispatch_tick) window can't
            // invalidate a scheduler-committed-but-not-yet-fired
            // Dispatch. set_drone_count's internal check is
            // `new_count >= in_flight`; this catches the additional
            // `pending_dispatches` slice on top. Widen to u32 for the
            // sum so the comparison can't itself overflow.
            let committed = u32::from(in_flight) + u32::from(pending_dispatches);
            if u32::from(new_total) < committed {
                return Err(DroneError::PendingDispatchesExceedCount {
                    in_flight,
                    pending_dispatches,
                    requested: new_total,
                });
            }
            s.station_index_mut()
                .set_drone_count(sid, mode, new_total)?;
            // On success: wake spatial-side immediately (ambient
            // wake_trace::current_tick bucket).
            s.station_index_mut().wake(sid);
        }
        // Phase 2: post-spatial-drop, cross-crate cache-dirty mark.
        let mut seg = core_segment_arc.lock().expect("segment lock poisoned");
        seg.mark_slot_banks_dirty_batch(&[sid]);
        Ok(())
    }

    /// Write a station's trip-energy `power_source` link.
    /// Called by [`crate::mutation::apply_wire_spatial_segment_batch`]
    /// (the `SetStationPowerSource` arm) AFTER station-ref, co-segment,
    /// and buffer-ref validation — this seam encapsulates the private
    /// `station_index_mut().set_power_source` mutator + the wake.
    ///
    /// Returns `DroneError::StationNotFound` if the segment is absent
    /// or the station is tombstoned at apply time (the same typed-error
    /// posture as [`Self::apply_station_drone_count_change`] — a silent
    /// `Ok(())` would record no per-op failure and desync the peers'
    /// failure lists).
    ///
    /// **Wake-neutral**: the link write itself wakes nothing — a
    /// re-linked sleeping station is picked up by the demand-gen timed
    /// retry (≤ one `CAPACITY_BROADCAST_INTERVAL` + 1), and keeping the
    /// op wake-free keeps scenario setups out of the wake-trace parity
    /// oracle (any wake diff across the cutover is a regression
    /// signal, so config ops must not mint new wakes).
    ///
    /// Lock order mirrors the drone-count seam: segment (liveness
    /// read, dropped) → spatial (link write). No cache-dirty
    /// mark — the link is spatial-owned state with no client
    /// station-cache projection.
    pub fn apply_station_power_source_change(
        &mut self,
        core: &Universe,
        segment: SegmentId,
        sid: SlotBankId,
        source: Option<(PowerBufferId, PowerBufferGeneration)>,
    ) -> Result<(), DroneError> {
        let Some(core_segment_arc) = core.segment_arc(segment) else {
            return Err(DroneError::StationNotFound);
        };
        {
            let core_seg = core_segment_arc.lock().expect("segment lock poisoned");
            if !core_seg.port_state().slot_banks().is_valid(sid) {
                return Err(DroneError::StationNotFound);
            }
        }
        let Some(m) = self.segment_spatial.get(&segment) else {
            return Err(DroneError::StationNotFound);
        };
        let mut s = m.lock().expect("spatial lock poisoned");
        s.station_index_mut().set_power_source(sid, source);
        Ok(())
    }

    /// Re-homes a placed station to `new_network` — the apply seam for the
    /// [`SpatialSegmentOp::SetStationNetwork`](crate::mutation::SpatialSegmentOp)
    /// wire op, called by the shared
    /// [`crate::mutation::apply_wire_spatial_segment_batch`] on **both**
    /// peers at the replicated `apply_at_tick` (lockstep). The caller has
    /// already ABA-validated the station ref and the target-network ref
    /// (liveness + wire-ABA generation); this seam re-checks segment /
    /// station liveness as defense in depth (typed
    /// `DroneError::StationNotFound`, matching the sibling seams).
    ///
    /// **The departure side is the station-removal template narrowed —
    /// the station survives.** Network *removal* (`RemoveDroneNetwork`)
    /// does no supplier scrub (the structural drop + liveness gate cover
    /// it), but a re-home leaves the old network alive with the station's
    /// stale advertisements in it, so the per-station eviction machinery
    /// the removal path owns is exactly what must run. The both-peer
    /// (lockstep) half is the `consume_structural` posture, NOT
    /// `remove_drone_network`'s server-only Phase 1.
    ///
    /// Steps (both peers unless marked server-only):
    /// 3. **No-op guard** — `new == current` succeeds with *no* side
    ///    effect (no sweep, no wake, no dirty-mark — wake-trace parity).
    /// 4. **Queued-demand scrub** (both peers) — drop the station's parked
    ///    demand messages (`scrub_demand_requests_for_station`); the
    ///    surviving old network would otherwise collect + schedule them
    ///    against a reservation a step-8 cancel already released.
    /// 5. **Replicated supplier-surface eviction** (both peers) —
    ///    `scrub_supplier_station_advertisements` drops the station from
    ///    the per-segment demand-gen caches + its segment's parked
    ///    capacity carriers. Server-only gating here would desync
    ///    fully-held mirrors (the `evicted_suppliers` carrier deliberately
    ///    excludes them).
    /// 6. **Coord-registry transfer** (both peers, mandatory) — drop the
    ///    station's entry from the old network's `station_coords` and
    ///    register it into the new network's (unchanged coordinates); the
    ///    scheduler resolves both supplier + demander coords per-network,
    ///    so without it the station is permanently unmatchable on the new
    ///    network.
    /// 7. **Membership write + wake** (both peers) — `set_network_membership`
    ///    + `wake` + cross-crate `mark_slot_banks_dirty_batch`.
    /// 8. **Wire-cancel sweep** (server-only) — release the demander-side
    ///    `pending_requests` reservations the old network held for the
    ///    station across three disjoint classes (network-side pending
    ///    demands / parked queued demands / this tick's decided-but-
    ///    unenqueued flights), each an `AgedOut` cancel applying at
    ///    `current + drone_pipeline_delay` on both peers.
    /// 9. **Scheduler-private state** (server-only) — drop the old
    ///    network's `supplier_cache` rows + push the `last_supplier_evictions`
    ///    carrier so unheld-world mirrors converge via `ingest_wire_evictions`.
    ///
    /// **In-flight flights complete untouched** — they baked
    /// `network_id` at schedule time and their segment-side legs are
    /// pre-enqueued peer-symmetric events; the station survives, so no
    /// bounce. `active_flights` is not scrubbed (the server's live
    /// bounce-react registry). The one new state this creates — the
    /// station's straddling flights living in the *old* network while its
    /// *current* one is the new network — is handled at station removal by
    /// the complement sweep in
    /// `cleanup_drone_network_for_removed_station`.
    ///
    /// Lock order mirrors the sibling seams: segment (liveness read,
    /// dropped) → spatial (snapshot + scrub + membership + wake, dropped) →
    /// `&mut self` universe-wide scrub / coord-registry / server-only
    /// sweep → segment (cache-dirty mark). No nested locks.
    pub fn apply_station_network_change(
        &mut self,
        core: &Universe,
        segment: SegmentId,
        sid: SlotBankId,
        new_network: DroneNetworkId,
    ) -> Result<(), DroneError> {
        // Between-tick ingress: the coord-registry transfer + the server-only
        // sweep below lock DroneNetwork state the scheduler worker owns while a
        // job is in flight — fail fast at the first post-panic touchpoint
        // instead of racing the worker (see the panic-poisoning contract on
        // `Self::tick`), matching every sibling DroneNetwork-locking ingress.
        assert!(
            !self.scheduler_job_in_flight,
            "apply_station_network_change with a scheduler job in flight — a panic escaped \
             tick() and the pipeline is poisoned; drop the SpatialSim instead of continuing \
             (see SpatialSim::tick's panic contract)"
        );
        let Some(core_segment_arc) = core.segment_arc(segment) else {
            return Err(DroneError::StationNotFound);
        };
        {
            let core_seg = core_segment_arc.lock().expect("segment lock poisoned");
            if !core_seg.port_state().slot_banks().is_valid(sid) {
                return Err(DroneError::StationNotFound);
            }
        }
        let Some(m) = self.segment_spatial.get(&segment) else {
            return Err(DroneError::StationNotFound);
        };
        let station_ref = SlotBankRef {
            segment,
            local: sid,
        };
        let is_mirror = self.is_client_mirror;
        let current_tick = core.current_tick();
        let drone_pipeline_delay = self.drone_pipeline_delay;

        // Spatial-guard scope: read the old network + static coords, snapshot
        // the class-1b queued demands BEFORE the step-4 scrub destroys them,
        // scrub the parked demand messages, then write the membership + wake.
        // All under the single spatial guard, dropped before the `&mut self`
        // universe-wide work below (segment-then-spatial lock order; no
        // nested locks).
        let (old_network, coords, queued_demand_ids) = {
            let mut s = m.lock().expect("spatial lock poisoned");
            let old_network = s.station_index().network_id(sid);
            // Step 3: no-op guard — same network ⇒ nothing changes. Return
            // before any wake / dirty-mark / sweep so the wake-trace oracle
            // sees no event.
            if old_network == new_network {
                return Ok(());
            }
            let coords = s.station_index().coordinates(sid);
            // Class-1b snapshot (server needs the ids for the ledger-release
            // cancels in step 8; computed on both peers but only emitted on
            // the server). MUST precede the scrub below.
            let queued_demand_ids = s
                .drone_queues()
                .queued_demand_request_ids_for_station(station_ref);
            // Step 4: both-peer queued-demand message scrub.
            s.drone_queues_mut()
                .scrub_demand_requests_for_station(station_ref);
            // Step 7 (part 1): membership write + wake, under the guard.
            s.station_index_mut()
                .set_network_membership(sid, new_network);
            s.station_index_mut().wake(sid);
            (old_network, coords, queued_demand_ids)
        };

        // Step 5 (both peers): replicated supplier-surface eviction — the
        // per-segment demand-gen caches + the station's segment carriers.
        self.scrub_supplier_station_advertisements(station_ref);

        // Step 6 (both peers, mandatory): coord-registry transfer old→new.
        // Not hashed (the per-world spatial hash covers only `segment_spatial`),
        // but the new network cannot schedule the station without its
        // `station_coords` entry, so the transfer runs uniformly on both peers
        // (disjoint field borrow: `drone_networks` vs the dropped spatial guard).
        if let Some(arc) = self.drone_networks.get(old_network) {
            arc.lock()
                .expect("drone network lock poisoned")
                .drop_station_coords(station_ref);
        }
        if let Some(arc) = self.drone_networks.get(new_network) {
            arc.lock()
                .expect("drone network lock poisoned")
                .register_station_coords(station_ref, coords);
        }

        // Steps 8 + 9 (server-only): the wire-cancel sweep + scheduler-private
        // state. Skipped wholesale on a mirror, which has no `pending_outputs`
        // and must not locally emit CancelOps (they are never broadcast and
        // would diverge from the server's authoritative fan-out).
        if !is_mirror {
            let apply_at_tick = current_tick.wrapping_add(drone_pipeline_delay);
            let mut sweep: Vec<CancelOp> = Vec::new();
            // Class 1: the old network's pending (un-scheduled) demands from
            // the station — combined retain + emit (the surviving network
            // would otherwise re-schedule them against a released reservation).
            if let Some(arc) = self.drone_networks.get(old_network) {
                sweep.extend(
                    arc.lock()
                        .expect("drone network lock poisoned")
                        .expire_pending_demands_for_station(station_ref, apply_at_tick),
                );
            }
            // Class 1b: the parked queued demands scrubbed in step 4. The
            // message scrub prevents scheduling; this cancel releases the
            // demander-side reservation at the same tick on every peer.
            for request_id in queued_demand_ids {
                sweep.push(CancelOp {
                    correlation: request_id,
                    network_id: old_network,
                    flight_id: FlightId::NONE,
                    demander_segment: segment,
                    disposition: FlightDisposition::AgedOut,
                    apply_at_tick,
                    flight: None,
                    target_never_enqueued: false,
                });
            }
            // Class 2: this tick's decided-but-not-yet-enqueued flights of the
            // OLD network whose demander is the station (PUSH → dst, PULL →
            // src, matching the enqueue-rejection composer). The
            // `target_never_enqueued` funnel below co-batches these with the
            // flight so the enqueue pre-pass drops the pair.
            if let Some(outputs) = self.pending_outputs.as_ref() {
                for flight in outputs
                    .flights
                    .iter()
                    .filter(|f| f.network_id == old_network)
                {
                    let demander = match flight.direction {
                        FlightDirection::Push => flight.dst,
                        FlightDirection::Pull => flight.src,
                    };
                    if demander != station_ref {
                        continue;
                    }
                    sweep.push(CancelOp {
                        correlation: flight.request_id,
                        network_id: old_network,
                        flight_id: flight.flight_id,
                        demander_segment: demander.segment,
                        disposition: FlightDisposition::AgedOut,
                        apply_at_tick,
                        flight: None,
                        target_never_enqueued: false,
                    });
                }
            }
            // Stamp `target_never_enqueued` through the SAME membership funnel
            // the removal cleanups use: a cancel whose correlation is a flight
            // still in `pending_outputs` is the suppression partner the
            // `pre_core` enqueue merge co-batches and drops (class 2);
            // class-1/1b correlations are absent ⇒ `false`.
            self.pending_drone_demand_expirations
                .extend(sweep.into_iter().map(|mut op| {
                    op.target_never_enqueued = self
                        .pending_outputs
                        .as_ref()
                        .is_some_and(|o| o.flights.iter().any(|f| f.request_id == op.correlation));
                    op
                }));
            // Step 9: drop the old network's scheduler `supplier_cache` rows
            // (server-only scheduler state) + record the eviction so a client
            // that does NOT hold this supplier's world drops the carrier-fed
            // phantom via `ingest_wire_evictions` (fully-held mirrors already
            // converged in step 5).
            if let Some(arc) = self.drone_networks.get(old_network) {
                arc.lock()
                    .expect("drone network lock poisoned")
                    .drop_supplier_cache_entries(station_ref);
            }
            self.last_supplier_evictions.push(station_ref);
        }

        // Step 7 (part 2): cross-crate cache-dirty mark, post-spatial-drop, so
        // `factory_client::services::sync_entities` re-derives the station's
        // `network_id` projection.
        let mut seg = core_segment_arc.lock().expect("segment lock poisoned");
        seg.mark_slot_banks_dirty_batch(&[sid]);
        Ok(())
    }

    /// Locks a segment's [`SegmentSpatialState`] and lends it to `f`.
    /// `None` if `seg_id` has no spatial state. The closure form keeps
    /// the `Mutex` guard internal — used by `factory-client`'s station
    /// cache-sync to read the spatial-side `station_index` for the
    /// `coordinates` / `network_id` join.
    pub fn with_segment_spatial<R>(
        &self,
        seg_id: SegmentId,
        f: impl FnOnce(&SegmentSpatialState) -> R,
    ) -> Option<R> {
        let guard = self
            .segment_spatial
            .get(&seg_id)?
            .lock()
            .expect("spatial lock poisoned");
        Some(f(&guard))
    }

    /// True if `seg_id` has registered spatial state — a lock-free liveness
    /// probe (a plain map lookup, no `Mutex` acquired, no mid-tick
    /// `debug_assert`). Used by the client render publish's unconditional
    /// per-pass prune of ghost projection buckets whose segment was removed.
    pub fn has_segment_spatial(&self, seg_id: SegmentId) -> bool {
        self.segment_spatial.contains_key(&seg_id)
    }
}

// =============================================================================
// Segment-lifecycle paired API (the SegmentSpatialState hand-off —
// `docs/claude/spatial-boundary.md` §7.4; seed uses the registered
// `SegmentId`)
// =============================================================================

impl SpatialSim {
    /// Adds a segment to `world_id` with an auto-generated ID, pairing
    /// the core install with the per-segment `SegmentSpatialState`
    /// seed.
    ///
    /// The drone-queues request-ID counter is seeded with the
    /// **registered** `SegmentId` returned by `core.add_segment`, so
    /// per-segment `RequestId` namespaces are distinct (one per
    /// registered segment). Seeding with a construction-time id
    /// captured before `core.add_segment` calls
    /// `set_id` would be wrong: for `Segment::new()` / `SegmentBuilder`
    /// callers that id
    /// is always the placeholder `(0, 0)` — letting multiple segments
    /// emit colliding `RequestId`s that silently drop at the
    /// network's `pending_demands: BTreeMap<RequestId, _>`.
    ///
    /// Pass a **station-empty**
    /// `Segment` — `core.add_segment`'s insertion-boundary
    /// `debug_assert` enforces it. Add stations via
    /// [`Self::commit_segment_batch_paired`] after attachment.
    ///
    /// Boot/setup API: mid-session use in networked mode silently
    /// desyncs every connected client — topology growth rides
    /// `UniverseOp::AddWorldSegment` on the lockstep wire (whose apply arm
    /// seeds the same spatial state via `on_segment_added`).
    pub fn add_segment(
        &mut self,
        core: &mut Universe,
        world_id: WorldId,
        segment: factory_core::world::Segment,
    ) -> Result<SegmentId, factory_core::world::AddSegmentError> {
        let id = core.add_segment(world_id, segment)?;
        let sp = Self::seed_segment_spatial_inner(id);
        self.segment_spatial.insert(id, Mutex::new(sp));
        Ok(id)
    }

    /// Inserts a segment with a specific ID into `world_id`, pairing
    /// the core install with the per-segment `SegmentSpatialState`
    /// seed (using the registered `id`, as in [`Self::add_segment`]).
    ///
    /// Pass a **station-empty** `Segment` — see
    /// [`Self::add_segment`], including its boot-fixture contract
    /// (mid-session networked use desyncs; ride `UniverseOp::AddWorldSegment`).
    pub fn insert_segment(
        &mut self,
        core: &mut Universe,
        world_id: WorldId,
        id: SegmentId,
        segment: factory_core::world::Segment,
    ) -> Result<(), factory_core::world::AddSegmentError> {
        core.insert_segment(world_id, id, segment)?;
        let sp = Self::seed_segment_spatial_inner(id);
        self.segment_spatial.insert(id, Mutex::new(sp));
        Ok(())
    }

    /// Seeds the per-segment `SegmentSpatialState` for a segment whose
    /// **core install happened through a different path** (the embedder
    /// owner-level segment APIs — `ListenHost`/`NetworkedClient`
    /// `add_segment`/`insert_segment` — funnel core insertion through
    /// `ClientWorldMut`, which also does client-side cache
    /// registration; it cannot reach `SpatialSim`). The segment-spatial
    /// lockstep
    /// is restored at the owner boundary by calling this immediately
    /// after the core install, seeded with the registered `id`
    /// (matching the paired [`Self::add_segment`]/[`Self::insert_segment`]
    /// wrappers).
    pub fn seed_segment_spatial(&mut self, id: SegmentId) {
        let sp = Self::seed_segment_spatial_inner(id);
        self.segment_spatial.insert(id, Mutex::new(sp));
    }

    /// Shared seed helper. Constructs a fresh `SegmentSpatialState`
    /// with its `DroneQueues` request-ID counter seeded to `id`.
    ///
    /// Sanity-check (#[cfg(feature = "sanity-check")]): asserts the
    /// `DroneQueues` seed equals `id` immediately after seeding. The
    /// invariant — every `segment_spatial` entry's seed equals its
    /// registered `SegmentId` — is the single fact that keeps per-segment
    /// `RequestId` namespaces distinct. The per-segment check
    /// is sufficient because the `SegmentId` allocation in
    /// `Universe::add_segment` / `insert_segment` is itself
    /// uniqueness-checked.
    fn seed_segment_spatial_inner(id: SegmentId) -> SegmentSpatialState {
        let mut sp = SegmentSpatialState::new();
        sp.drone_queues_mut().seed_request_id_counter(id);
        #[cfg(feature = "sanity-check")]
        debug_assert_eq!(
            sp.drone_queues().seed_segment_id(),
            id,
            "DroneQueues seed must equal registered SegmentId — \
             colliding seeds let multiple segments emit identical \
             RequestIds that silently drop at the network BTreeMap"
        );
        sp
    }

    /// Drops a segment's `SegmentSpatialState` (the remove-side
    /// lockstep for the embedder owner-level `remove_segment` path,
    /// whose core remove + client-cache clear funnel through
    /// `ClientWorldMut`). No-op if absent (idempotent).
    pub fn drop_segment_spatial(&mut self, id: SegmentId) {
        self.segment_spatial.remove(&id);
    }

    /// Reconciles `segment_spatial` with `core`'s live segment set
    /// (the lazy-reconcile safety net,
    /// `docs/claude/spatial-boundary.md` §7.4). The explicit paired
    /// hooks
    /// (`add_segment`/`insert_segment`/`remove_segment` and the embedder
    /// owner-level seed/drop) keep the two in lockstep with the seed
    /// derived from the registered `SegmentId`; this is
    /// the safety net for the bare embedder paths that cannot reach
    /// `SpatialSim` (pervasive in the integration harnesses:
    /// `Universe::add_segment` before `DedicatedServer::new` builds a
    /// fresh empty `SpatialSim`, and `ClientWorldMut`-direct inserts
    /// on client mirrors).
    ///
    /// Common-path cost is O(1) (the explicit perf constraint): the
    /// hooks keep `segment_spatial.len() == core.segment_count()`, so
    /// the no-direct-add case returns after a single length compare
    /// (zero per-segment work). The slow path (a bare add/remove, so
    /// counts differ) drops stale entries then seeds missing ones with
    /// the registered `seg_id`; lockstep-safe (server and client
    /// reconcile identically from their own `core`), and the
    /// determinism parity oracle is unaffected (it uses the explicit
    /// paired path so its entries pre-exist and this fast-returns). A
    /// pure add+remove with no intervening tick via two bare paths
    /// (counts coincidentally equal, keys differ) is not exercised by
    /// any flow (embedders tick between segment-set changes) and is
    /// the accepted simple-handling edge.
    /// `&self` clone of a segment's `SegmentSpatialState` for the
    /// capture surfaces (`spatial_snapshot` / `segment_spatial_touching_world`),
    /// materializing the **deterministic seeded-empty** state for a
    /// segment added via a *bare* embedder path and not yet ticked (no
    /// `segment_spatial` entry — these `&self` captures run between
    /// ticks, before the tick-start [`Self::reconcile_segment_spatial`]).
    /// Byte-consistent with the reconcile: a not-yet-ticked bare-added
    /// segment has zero drone activity, so its spatial state IS exactly
    /// `SegmentSpatialState::new()` + `seed_request_id_counter(seg_id)`
    /// whether materialized here on-the-fly or by the next tick's
    /// reconcile (server & client compute the identical value from
    /// their own `core` ⇒ lockstep-safe; the determinism oracle uses
    /// the explicit paired path so its entry always exists ⇒ the
    /// `Some` branch).
    /// Preserves the "snapshot/bundle valid immediately after
    /// add (no intervening tick)" contract while the capture surfaces
    /// stay `&self`.
    fn segment_spatial_clone_or_seeded(&self, seg_id: SegmentId) -> SegmentSpatialState {
        match self.segment_spatial.get(&seg_id) {
            Some(m) => m.lock().expect("spatial lock poisoned").clone(),
            None => Self::seed_segment_spatial_inner(seg_id),
        }
    }

    fn reconcile_segment_spatial(&mut self, core: &Universe) {
        if self.segment_spatial.len() == core.segment_count() {
            return; // common no-direct-add path — O(1), explicit hooks held lockstep
        }
        // A bare add/remove happened. Drop stale entries (segment
        // removed via a bare path — leaving it would clone a phantom
        // into `spatial_snapshot` ⇒ a determinism divergence), then
        // seed any missing entry (segment added via a bare path).
        self.segment_spatial
            .retain(|sid, _| core.world_for_segment(*sid).is_some());
        for (seg_id, _) in core.all_segments_with_ids() {
            self.segment_spatial
                .entry(seg_id)
                .or_insert_with(|| Mutex::new(Self::seed_segment_spatial_inner(seg_id)));
        }
    }

    /// Removes a segment from the universe, dropping its
    /// `SegmentSpatialState` in lockstep. Preserves
    /// `Universe::remove_segment`'s return-value semantics (`true` if
    /// the segment existed).
    pub fn remove_segment(&mut self, core: &mut Universe, segment: SegmentId) -> bool {
        // Between-tick ingress: the cleanup below locks DroneNetwork
        // state the scheduler worker owns while a job is in flight (see
        // the panic-poisoning contract on [`Self::tick`]).
        assert!(
            !self.scheduler_job_in_flight,
            "remove_segment with a scheduler job in flight — a panic escaped tick() and the \
             pipeline is poisoned; drop the SpatialSim instead of continuing (see \
             SpatialSim::tick's panic contract)"
        );
        // Clean the drone network for this segment's stations BEFORE
        // dropping the spatial entry and the core segment (the collection reads
        // both), matching the per-station removal seam. Otherwise the network's
        // supplier_cache / pending demands / in-flight trips for the removed
        // segment's stations leak, letting the scheduler dispatch a flight
        // whose supplier segment is absent → a `Deposit` with no matching
        // `Withdraw` (item creation). Server-authoritative-gated inside.
        self.cleanup_drone_state_for_removed_segment(core, segment);
        self.segment_spatial.remove(&segment);
        core.remove_segment(segment)
    }

    /// Reset the per-segment scheduler-event drain counter that backs
    /// [`crate::SegmentSpatialState::drain_scheduler_events_at`]'s
    /// channel-ownership debug-assert.
    /// Iterates `segment_spatial` and resets each entry. Invoked by
    /// `SpatialSim::pre_core` at tick start, paralleling
    /// [`factory_core::world::Universe::reset_per_tick_segment_drain_counters`]
    /// for the core-resident counters
    /// (`Segment::take_port_observables` +
    /// `SegmentPortState::drain_effects_at`).
    ///
    /// `&self` despite mutating per-segment state: each entry lives
    /// behind `Mutex<SegmentSpatialState>`, so the lock acquisition is
    /// the mutation gate. Iteration only happens under
    /// `#[cfg(debug_assertions)]`; release builds compile to an empty
    /// body. Locks are uncontended at the orchestrator-tick boundary.
    pub fn reset_segment_spatial_drain_counters(&self) {
        #[cfg(debug_assertions)]
        {
            for state_mutex in self.segment_spatial.values() {
                let mut state = state_mutex.lock().expect("spatial lock poisoned");
                state.reset_per_tick_drain_counters();
            }
        }
    }

    /// Drops a world from the local universe cache, dropping every
    /// owned segment's `SegmentSpatialState` in lockstep and scrubbing
    /// the drone networks' scheduler-facing bookkeeping for the
    /// removed segments. Preserves `Universe::remove_world_cache`'s
    /// return-value semantics (`None` if the world wasn't present).
    ///
    /// On a server the scrub is a defensive no-op (debug-asserted):
    /// the `UniverseOp::RemoveWorld` apply runs
    /// [`Self::cascade_drone_state_for_removed_world`] first, which
    /// already cleared every matching entry and killed/converted the
    /// affected flights. On a client mirror — which skips the cascade
    /// (no scheduler, no local [`CancelOp`] emission) — the scrub is
    /// what drops the demander/supplier-keyed `pending_demands` /
    /// `pending_dispatches` / `supplier_cache` entries that would
    /// otherwise dangle until a full resync. Mirror flight state is
    /// deliberately untouched: it converges through the server's
    /// per-flight cancel wire path.
    pub fn remove_world_cache(
        &mut self,
        core: &mut Universe,
        world_id: WorldId,
    ) -> Option<factory_core::world::RemovedWorldCache> {
        // Get the world's segment list from `core` BEFORE delegating
        // (post-remove the world is gone). `remove_world_cache`
        // returns exactly this segment set in `BTreeSet`-sorted
        // order, so dropping `segment_spatial` for those ids covers
        // exactly the removed world's segments.
        let removed = core.remove_world_cache(world_id)?;
        // Addon-side scrub over the returned segment set (the between-tick
        // scheduler-in-flight assert + the network/cache scrubs live in the
        // shared helper).
        self.scrub_removed_world_addon_state(world_id, &removed);
        Some(removed)
    }

    /// Addon-side scrub for a world whose **core** cache has ALREADY been
    /// dropped (the caller holds the returned [`RemovedWorldCache`]). Does
    /// everything [`Self::remove_world_cache`] does *except* the
    /// `core.remove_world_cache` call itself: drops the world's construction
    /// buckets + flight-render entries, the removed segments'
    /// `SegmentSpatialState` + ghost render cursors, and scrubs the
    /// drone-network + surviving-segment demand-gen caches for the removed
    /// segments.
    ///
    /// The full-resync world-set reconcile uses this: core's
    /// `apply_universe_context` is authoritative for the world set and
    /// already removed the absent worlds (returning their caches), so
    /// re-calling `core.remove_world_cache` would return `None` and skip the
    /// entire addon scrub — the "must not re-drop core" pitfall. This is the
    /// mirror-side scrub only; server callers reach the same code through
    /// [`Self::remove_world_cache`] after the station cascade.
    ///
    /// [`RemovedWorldCache`]: factory_core::world::RemovedWorldCache
    pub fn scrub_removed_world_addon_state(
        &mut self,
        world_id: WorldId,
        removed: &factory_core::world::RemovedWorldCache,
    ) {
        // Between-tick ingress: the scrub below locks DroneNetwork
        // state the scheduler worker owns while a job is in flight
        // (see the panic-poisoning contract on [`Self::tick`]).
        assert!(
            !self.scheduler_job_in_flight,
            "scrub_removed_world_addon_state with a scheduler job in flight — a panic escaped \
             tick() and the pipeline is poisoned; drop the SpatialSim instead of continuing (see \
             SpatialSim::tick's panic contract)"
        );
        // Drop this world's construction buckets (build queue / drone pool /
        // in-flight flights / build time). Lives here — the shared mirror
        // bookkeeping scrub — so BOTH the world-removal path
        // (`on_world_removed`, both peers via `apply_universe_op`) and the
        // client world-UNSUBSCRIBE path (`handle_world_unsubscribed_inner`) drop
        // it; otherwise an unsubscribe would strand the world's construction
        // pool/build-time (the stale-WorldId-reuse hazard). World-keyed, so
        // independent of the segment scrubs below.
        self.construction.remove_world(world_id);
        // Drop this world's construction-flight render entries: unlike
        // logistics flights there is no per-flight cancel wire to converge
        // through, so this scrub-site drop is the primary path.
        self.drop_construction_flight_render_for_world(world_id);
        for seg in &removed.segments {
            self.segment_spatial.remove(seg);
            // Drop the removed segment's ghost render cursor (bounds the map;
            // the client prunes its bucket via the segment-liveness check).
            self.ghost_render_generations.remove(seg);
        }
        let removed_set: BTreeSet<SegmentId> = removed.segments.iter().copied().collect();
        let scrubbed = self.scrub_drone_networks_for_removed_segments(&removed_set);
        debug_assert!(
            self.is_client_mirror() || scrubbed == 0,
            "server-side remove_world_cache scrubbed {scrubbed} stale drone-network entries \
             — the station cascade (cascade_drone_state_for_removed_world) must run before \
             the world cache drops"
        );
        // Scrub the removed world's suppliers from the SURVIVING
        // segments' replicated demand-gen caches (the removed segments'
        // own caches were just dropped above). Server and mirror both
        // need this — the cascade / network scrub above only touch the
        // network caches.
        self.scrub_segment_caches_for_removed_segments(&removed_set);
    }
}

// =============================================================================
// SpatialSim::tick — the single-addon composition driver
// =============================================================================

impl SpatialSim {
    /// Run the universe for a single tick.
    ///
    /// The single-addon convenience driver: exactly
    /// `CompositionDriver::run(core, &mut [self])` followed by
    /// [`Self::take_outputs`]. Owns the scheduler-facing phases via the
    /// [`crate::composition::Addon`] hooks below and delegates the
    /// closed deterministic core tick to `core`'s `pub` phase seams
    /// (sequenced by the orchestrator).
    ///
    /// Returns the [`NetworkOutputs`] produced by the drone scheduler.
    /// Server-mode drivers use this to drive per-client wire fan-out
    /// (see `docs/claude/drone-subsystem.md` §5). Client-mirror drivers
    /// (`is_client_mirror == true`) skip the scheduler entirely — the
    /// collected segment messages are drained and dropped (no worker,
    /// no echo) — and return [`NetworkOutputs::default()`].
    ///
    /// # Panic poisoning
    ///
    /// A panic that escapes this method (or `CompositionDriver::run`)
    /// between the `pre_core` scheduler hand-off and the `post_core`
    /// barrier leaves the worker computing against `DroneNetwork`
    /// state it owns. The pipeline is then POISONED: do not continue
    /// using this `SpatialSim` — drop it (its `Drop` joins the
    /// worker). Every between-tick ingress that touches network state
    /// (`commit_segment_batch_paired`, `remove_segment`,
    /// `cascade_drone_state_for_removed_world`, `remove_world_cache`,
    /// `spatial_snapshot` / `spatial_universe_context`, the next
    /// tick's hand-off)
    /// unconditionally asserts no job is in flight, so an embedder
    /// that catches the panic and continues fails fast at the first
    /// touchpoint instead of racing the worker.
    pub fn tick(&mut self, core: &mut Universe) -> NetworkOutputs {
        // The `&mut [self as &mut dyn Addon]` reborrow ends when `run`
        // returns, so the post-`run` `take_outputs()` is a fresh
        // borrow.
        //
        // After the tick, per-tick sync bitmaps are available on each
        // segment (sync_executed_factories/belts/routers from
        // `segment.run()`; sync_satisfaction_changed from the power
        // phase inside `run_closed_tick_core_pre`) — embedders read them
        // post-`tick`.
        crate::composition::CompositionDriver::run(
            core,
            &mut [self as &mut dyn crate::composition::Addon],
        );
        // This convenience wrapper IS an embedder, so it fulfils the
        // embedder half of the both-peer synchronous construction power
        // drain right here — post-run, before the caller can read
        // end-of-tick state — the same boundary-relative position the
        // production embedders use (server bridge / client construction
        // ingest, which run their own copies of this step because they
        // drive `CompositionDriver::run` directly).
        let drains = self.take_due_construction_power_drains();
        if !drains.is_empty() {
            for d in &drains {
                if let Some(seg_arc) = core.segment_arc(d.segment) {
                    seg_arc
                        .lock()
                        .expect("segment lock poisoned")
                        .power_buffer_arrays_mut()
                        .drain_checked(d.buffer, d.buffer_generation, d.amount);
                }
            }
            self.settle_construction_power_drains(&drains);
        }
        self.take_outputs()
    }
}

/// The drone subsystem as a composition
/// [`Addon`](crate::composition::Addon).
///
/// [`pre_core`](crate::composition::Addon::pre_core) is the single
/// ordered handoff into the tick: reconcile `segment_spatial` with
/// core's live segment set, collect + schedule (the drone scheduler),
/// enqueue this tick's future-stamped flight effects/cancels, then
/// apply this tick's DUE effects (the per-segment drain).
/// [`post_core`](crate::composition::Addon::post_core) reacts to the
/// completed wave: station-wake observables, next-tick demand
/// generation, capacity broadcasts, and the capacity/buffer swap. The
/// orchestrator ([`crate::composition::CompositionDriver::run`]) owns
/// the core seams, the `world_tick` span, the wake-trace ambient tick,
/// and the single trailing `advance_tick`.
impl crate::composition::Addon for SpatialSim {
    fn pre_core(&mut self, core: &Universe) {
        // ===== Section 1 — reconcile: lockstep `segment_spatial` +
        // tick-start channel-counter reset + tick-start
        // debug-asserts. =====
        //
        // §7.4 lazy reconcile (docs/claude/spatial-boundary.md): keep
        // `segment_spatial` in lockstep with `core`'s live segment set
        // before any per-segment access below. O(1) in the common
        // no-direct-add path (explicit hooks held the counts equal);
        // only the bare-embedder-add/remove path pays the slow scan.
        self.reconcile_segment_spatial(core);

        // Construction subsystem. All three passes touch only
        // `self.construction` / `self.segment_spatial` (the build queue, depot,
        // flight SoA, ghost rows) — never the worker-owned `DroneNetwork` — so
        // they are safe here, before the scheduler hand-off below. Order is
        // load-bearing (design §11):
        //   reconcile orphans → advance flights → (server) dispatch.
        //
        // The previous tick's due power drains must be gone: the embedder
        // contract is to take + apply them at its post-wave position every
        // tick (server bridge / client construction ingest) — a leftover here
        // means a missed drain and a diverged buffer charge.
        debug_assert!(
            self.pending_power_drains.is_empty(),
            "pending construction power drains not drained last tick — the embedder must \
             take_due_construction_power_drains() + apply them every tick"
        );
        // (a) Orphan cleanup (both peers): drop dead-segment build-queue
        //     ghosts, turn dead-ghost Outbound flights around, and tear down
        //     dead-segment depots, so the dispatch loop sees only live work.
        self.reconcile_construction_orphans(core);
        // (b) Reset this tick's output accumulator. The advance + decider append
        //     to it; the server bridge drains it via `take_construction_outputs`
        //     after the run. (Resetting here — rather than overwriting in the
        //     decider — lets the both-peers advance append its commits before
        //     the server-only decider runs.)
        self.last_construction_outputs = ConstructionOutputs::default();
        // (b′) Retire strictly-past logistics trip-energy ledger
        //      entries BEFORE Section 2's `enqueue_outputs`
        //      reads the ledger in its commit gates — a drain that
        //      applied at its own tick's wave head is now reflected in
        //      the live charge. Mirror no-op (empty ledger).
        self.sweep_power_drain_ledger(core.current_tick());
        // (c) Advance flights (both peers, ungated): flip Outbound→Returning at
        //     arrival (the server emits the born-config commit-request) and
        //     complete + free the pool at return. Runs BEFORE dispatch so a
        //     drone returning this tick is available for this tick's dispatch.
        self.advance_construction_flights(core);
        // (d) Dispatch (server-only): drain buffered placements + fly a free
        //     drone to each queued ghost. Mirrors skip it and replay the
        //     placements/dispatches from the broadcast `ConstructionEvent`s.
        if !self.is_client_mirror {
            self.run_construction_decider(core);
        }

        // Apply wire-carried supplier evictions BEFORE this tick's
        // demand-gen (`post_core`). The removal dual of the capacity carrier,
        // but it must land PRE-gen, not post-gen like capacity: the server
        // evicts a removed supplier at mutation-apply (before its own
        // demand-gen), so a client that holds only the demander world must drop
        // the carrier-fed phantom before its demand-gen runs — otherwise it
        // reserves against a gone supplier for one tick and its per-world hash
        // diverges. Reuses the SAME `scrub_supplier_station_advertisements` the
        // server's `consume_structural` runs (the removed supplier's segment is
        // unheld here, so that scrub's carrier-half no-ops), so the eviction is
        // byte-identical to the server's. No-op on the server
        // (`pending_wire_evictions` is always empty there).
        //
        // Deliberately does NOT scrub the per-network `DroneNetwork.supplier_cache`
        // (which the server's removal cascade `cleanup_for_removed_station` also
        // drops): that cache is scheduler-only — its sole writer
        // (`ingest_capacity_updates`, in `run_drone_networks_with_pending`) is
        // gated off on a mirror, so it is never maintained per-tick here, is not
        // in any per-world checksum (`world_state_hash` hashes only
        // `segment_spatial`), is never read on a mirror, and is re-installed
        // byte-for-byte by the next resync. Scrubbing it would be inert.
        let evicted = std::mem::take(&mut self.pending_wire_evictions);
        for station in evicted {
            self.scrub_supplier_station_advertisements(station);
        }

        // Reset the per-segment channel-ownership debug counter for
        // `SegmentSpatialState::drain_scheduler_events_at`.
        // Parallels `core.reset_per_tick_segment_drain_counters()`
        // (called by `CompositionDriver::run` for the core-resident
        // counters); the addon owns the spatial side because
        // `factory-core` doesn't see `SegmentSpatialState`. Debug-only
        // (release compiles to a no-op body); placed in this addon's
        // first hook, before any subsequent drain could race.
        self.reset_segment_spatial_drain_counters();

        // `Segment.port_observables` is the **tick-time** wake channel
        // — filled during `run_closed_tick_core_wave` by
        // `wake_slot_neighbors` upstream + `wake_station`;
        // drained in `post_core` via `take_port_observables()`. The
        // commit-time half rides `CommitResult.port_observables`
        // (return-value Vec on `commit_segment_batch_paired`'s commit
        // pass) and never touches this field — so the "empty at tick
        // start" invariant holds even across mutation-ingress between
        // ticks. A non-empty entry here means either the previous
        // tick's `post_core` did not run (broken driver) or a new
        // push site bypassed the contract — both regressions. Field
        // is `pub(super)` + `port_observables_len_for_sanity_check`
        // is the narrow public accessor for this check (drain uses
        // the sibling `take_port_observables()`).
        #[cfg(feature = "sanity-check")]
        for (seg_id, seg_arc) in core.all_segments_with_ids() {
            let seg = seg_arc.lock().expect("segment lock poisoned");
            let port_observables_len = seg.port_observables_len_for_sanity_check();
            debug_assert!(
                port_observables_len == 0,
                "Segment.port_observables non-empty at tick start for segment {seg_id:?} \
                 (len={port_observables_len}) — last tick's post_core didn't drain it, OR a \
                 new pusher leaked",
            );
            // The sibling applied-withdraw log has the same
            // lifecycle (filled by the wave-head apply, drained by this
            // addon's `post_core` into `rebuild_pickup_broadcasts`) and
            // the same tick-boundary invariant.
            let applied_port_withdraws_len = seg.applied_port_withdraws_len_for_sanity_check();
            debug_assert!(
                applied_port_withdraws_len == 0,
                "Segment.applied_port_withdraws non-empty at tick start for segment {seg_id:?} \
                 (len={applied_port_withdraws_len}) — last tick's post_core didn't drain it, \
                 OR a new pusher leaked",
            );
            // The deposit-bounce log shares that lifecycle (filled by
            // the wave-head apply on a cross-item bounce, drained by this
            // addon's `post_core`) and the same tick-boundary invariant.
            let deposit_bounces_len = seg.deposit_bounces_len_for_sanity_check();
            debug_assert!(
                deposit_bounces_len == 0,
                "Segment.deposit_bounces non-empty at tick start for segment {seg_id:?} \
                 (len={deposit_bounces_len}) — last tick's post_core didn't drain it, \
                 OR a new pusher leaked",
            );
            // The withdraw-bounce log shares the same lifecycle +
            // tick-boundary invariant.
            let withdraw_bounces_len = seg.withdraw_bounces_len_for_sanity_check();
            debug_assert!(
                withdraw_bounces_len == 0,
                "Segment.withdraw_bounces non-empty at tick start for segment {seg_id:?} \
                 (len={withdraw_bounces_len}) — last tick's post_core didn't drain it, \
                 OR a new pusher leaked",
            );
        }

        // (Wake-trace ambient tick: owned by `CompositionDriver::run`,
        // stamped before any addon hook — see the composition module
        // doc, "Ambient tick contract".)
        //
        // `structural_log` is drained per-commit by
        // `SpatialSim::commit_segment_batch_paired` (immediately
        // after the add-mirror, so the spatial-side `station_index` is
        // freshly populated when `consume_structural` performs its
        // `port → network_id` join). At tick start the log MUST be
        // empty — bare commits cannot push (the bare-commit
        // station-op assertion gates all producers of
        // `StructuralEvent`), and every paired commit drains at its
        // tail. A non-empty entry here means a regression: a paired
        // commit's drain was bypassed, or a new producer leaked.
        debug_assert!(
            core.structural_log_is_empty(),
            "structural_log non-empty at tick start — a paired commit \
             leaked an entry or a new producer bypassed the per-commit \
             drain."
        );

        // ===== Section 2 — enqueue + hand-off: the pipelined scheduler
        // step. The scheduler runs one tick deep on the
        // persistent SpatialSim-owned worker, overlapping the core
        // wave. This tick ENQUEUES the outputs the
        // worker decided during tick N-1, then hands off a fresh frozen
        // snapshot. Only the scheduler's
        // *input* is one tick stale (+1 tick demand→dispatch latency,
        // the accepted tradeoff). =====
        let current_tick = core.current_tick();

        // ---- ENQUEUE the tick-(N-1)-decided outputs (the
        // single ordered merge point). `pending_outputs` was stashed by
        // last
        // tick's `post_core` join; `None` on the bootstrap tick (no
        // decisions yet — the first tick enqueues only the
        // cleanup-merge) and always `None` on client mirrors (no
        // worker; mirrors receive authoritative drone outputs on the
        // wire), so a mirror's enqueue is always the cleanup-merge only.
        let mut outputs = self.pending_outputs.take().unwrap_or_default();

        // The cleanup-merge (station-removal `CancelOp`s buffered into
        // `pending_drone_demand_expirations` by the removal cleanups —
        // the per-commit `consume_structural`, the `RemoveWorld`
        // `cascade_drone_state_for_removed_world`, and the wholesale
        // `cleanup_drone_state_for_removed_segment`, all via
        // `cleanup_drone_network_for_removed_station`, which stamps
        // `target_never_enqueued` against `pending_outputs`) folds into
        // `outputs` here — so a cleanup cancel and the pending-decided
        // flight it targets are ALWAYS co-batched for the suppression
        // pre-pass. Then `enqueue_outputs` runs the bundle pre-pass +
        // routes flight events + cancels onto the server's segments
        // BEFORE this tick's cancel-drain / effect-drain in Section 3.
        // Ordering invariant: everything enqueued here is
        // future-stamped `≥ N+1` (the worker was told THIS tick as its
        // `enqueue_tick` — its spawn tick + 1 — and stamps everything
        // `enqueue_tick + drone_pipeline_delay`, delay floored ≥ 1), so this tick's
        // `drain_effects_at(N)` / cancel `remove(&N)` never see it;
        // `cancel()` reads no `active_flights`. The
        // capacity-bookkeeping + `swap_buffers` half runs
        // post-demand-gen (`sync_capacity_and_swap`, the tail of
        // `post_core`) — it depends on this tick's demand-gen output.
        outputs
            .demand_expirations
            .extend(std::mem::take(&mut self.pending_drone_demand_expirations));
        let retired = self.enqueue_outputs(core, &mut outputs);

        // Reconciliation: retire each rejected flight's
        // network-side state (pending_dispatches entry + flight row)
        // NOW, while the networks are still driver-owned — before the
        // hand-off below. Leaving the phantom row to time-based healing
        // would let a LATER station removal walk it and emit a second
        // cancel for the same correlation (flag stamped `false` by then
        // ⇒ a `Converted` cancel trips the missing-Return assert).
        for (network_id, flight_id, request_id) in retired {
            if let Some(arc) = self.drone_networks.get(network_id) {
                arc.lock()
                    .expect("drone network lock poisoned")
                    .retire_rejected_flight(flight_id, request_id);
            }
        }

        // Stash this driver tick's ENQUEUED outputs (decided last tick,
        // accepted-set filtered) into the non-projected `last_outputs`
        // scratch; recovered by [`SpatialSim::take_outputs`] after the
        // orchestrator's `run` — exactly what the embedder must fan out
        // on THIS tick's wire so client ingest stamps match server
        // enqueue stamps. NOT read by the drain below or by
        // `post_core`. Excluded from `spatial_snapshot()` ⇒ never
        // enters `state_hash` / `to_save_bytes` / resync
        // (`pending_outputs`, by contrast, IS serialized).
        self.last_outputs = outputs;

        // ---- Collect → frozen snapshot → HAND-OFF. Drain
        // segment outgoing drone queues into a frozen snapshot.
        // `collect` touches only segment `drone_queues` pending buffers
        // — disjoint from everything the closed-core phases touch — so
        // the worker reads a stable input. Runs AFTER the enqueue above
        // (the enqueue writes only apply queues / cancel queue / dirty
        // bitmaps, never the collected buffers), so this tick's
        // Section-3
        // pickup-rebroadcast pushes land before the NEXT tick's collect.
        //
        // `is_client_mirror` gate: mirrors collect-and-drop (the drain
        // side effect must be preserved) and never spawn the worker.
        // Network-free servers with nothing collected take the same
        // skip: the scheduler pass would be a pure no-op (its empty
        // outputs normalize to `None` at the barrier), so skipping the
        // hand-off is byte-identical, and a drone-free server never
        // spawns the worker thread or pays the per-tick channel
        // round-trips.
        // The hand-off passes the split clocks (`enqueue_tick = N+1` =
        // the tick the outputs will be enqueued at; `decide_tick =
        // N` for `advance_flights` — see
        // `run_drone_networks_with_pending`), `Arc` clones of the
        // network list (the worker owns `DroneNetwork` state from
        // hand-off to join), and a registry clone. The worker computes
        // during `core_pre` + the wave + post_core's demand-gen;
        // `post_core`'s tail joins.
        // Lazy-prune the now-closed reconfiguration locks from the
        // canonical store. This runs EVERY tick — not only when a scheduler job
        // is handed off below — so a network-less or otherwise-idle server
        // cannot accumulate expired locks (the prune is the sole normal-apply
        // removal). On a client mirror / lock-free server the store is empty, so
        // it is an O(1) no-op. A scheduled reconfig applies in core at tick `A`
        // (before this hand-off), and this hand-off (`enqueue_tick = A + 1 > A`)
        // prunes its lock — so the accept-gate's `apply_at_tick > now` query
        // never sees a stale lock.
        let enqueue_tick = current_tick.wrapping_add(1);
        let delay = self.drone_pipeline_delay;
        self.prune_closed_reconfig_locks(enqueue_tick);

        let collected = self.collect_pending_from_segments(core);
        if self.is_client_mirror || (self.drone_networks.is_empty() && collected.is_empty()) {
            drop(collected);
        } else {
            let networks: Vec<(DroneNetworkId, Arc<Mutex<DroneNetwork>>)> = self
                .drone_networks
                .iter()
                .map(|(id, arc)| (id, Arc::clone(arc)))
                .collect();
            let job = SchedulerJob {
                collected,
                networks,
                enqueue_tick,
                decide_tick: current_tick,
                delay,
                registry: self.transport_cost_registry.clone(),
            };
            self.hand_off_scheduler_job(job);
        }

        // ===== Section 3 — cancels + the per-segment SPATIAL drain,
        // the tail of `pre_core`. The SUBSTRATE half
        // (effect_apply_queue → the three substrate arms) is
        // core-owned: it applies at the **wave head**
        // (`Segment::apply_due_port_effects`, the first statement of
        // `Universe::prepare_and_run_segment`), so this hook does not
        // touch it. Only the agent-domain scheduler events
        // (Dispatch / Return / DeliveryCleanup) drain here — they must
        // stay ADJACENT to the cancel sweeps below (a same-tick
        // `Converted` re-queue lands on `scheduler_apply_queue` and is
        // drained by this very loop), and the resulting
        // spatial-before-substrate order is state-equivalent because
        // every spatial/substrate pair touches disjoint saturating
        // fields (reservoir vs cargo slot; `reserved_incoming` via
        // DeliveryCleanup vs `item_count` via the wave-head deposit —
        // see the `composition` module doc, "The in-wave apply
        // contract"). =====
        //
        // `current_tick` is the binding from Section 2 above: no seam
        // (hence no `advance_tick`) runs between there and here within
        // this single hook, so it is unchanged.

        // -- drone: apply due cancellations BEFORE flight events so
        // cancelled flights' queued events are swept ahead of any state
        // mutation. Server populates the queue from
        // `enqueue_outputs` above (via `queue_cancel`); clients from
        // the wire-ingest path.
        self.apply_due_demand_expirations(core, current_tick);

        // -- drone: auto-cleanup of completed flights — keep the render
        // registries bounded across long sessions. Margin gives renderers
        // a few ticks of grace for the trail to fade. Both the logistics
        // and construction render registries share the margin.
        self.cleanup_completed_flights(current_tick, Self::ACTIVE_FLIGHT_RENDER_MARGIN);
        self.cleanup_construction_flight_render(current_tick, Self::ACTIVE_FLIGHT_RENDER_MARGIN);

        // -- drone pre-phase: drain the per-segment SPATIAL scheduler
        // queue. One segment-lock + spatial-lock pair per segment, in
        // `all_segments_with_ids()` order. Cancellations were applied
        // by `apply_due_demand_expirations` above — that adjacency is
        // load-bearing (a same-tick `Converted` re-queue must be
        // drained by this loop). The substrate `effect_apply_queue`
        // drain is core-owned (the wave-head
        // `Segment::apply_due_port_effects`); applying the scheduler
        // events here, BEFORE the wave, keeps the capacity-join
        // invariant for
        // free: `rebuild_pickup_broadcasts` (in `post_core`) joins
        // the wave's applied log against POST-Dispatch reservoir
        // values. The Return-tick wake fires in
        // `apply_scheduler_event(Return)` under the ambient
        // `wake_trace::current_tick` the orchestrator stamped at tick
        // start.
        {
            let _span = info_span!("segment_pre_phase").entered();
            for (seg_id, segment_arc) in core.all_segments_with_ids() {
                let mut segment = segment_arc.lock().expect("segment lock poisoned");
                let mut spatial = self
                    .segment_spatial
                    .get(&seg_id)
                    .expect("segment_spatial entry missing")
                    .lock()
                    .expect("spatial lock poisoned");
                let id = segment.id();
                let scheduler_events = spatial.drain_scheduler_events_at(current_tick);
                // Collect every station this
                // loop dirties for the client cache (the scheduler
                // half — Dispatch/Return owner reservoir counts +
                // DeliveryCleanup's `reserved_incoming` clear, all
                // mirrored by `StationCacheEntry`). The SUBSTRATE half
                // is marked at the apply:
                // `Segment::apply_due_port_effects` marks the
                // withdraw/deposit stations dirty per-arm.
                // Gated on `client-cache-tracking`:
                // `mark_stations_dirty_batch` compiles to a no-op
                // without the feature, so the alloc + sort + dedup +
                // mark is pure waste on server-only builds.
                #[cfg(feature = "client-cache-tracking")]
                let mut affected_stations: Vec<SlotBankId> =
                    Vec::with_capacity(scheduler_events.len());
                let port = segment.port_state_mut();
                for se in &scheduler_events {
                    crate::segment_spatial_state::apply_scheduler_event(
                        port,
                        &mut spatial,
                        id,
                        current_tick,
                        se,
                    );
                    #[cfg(feature = "client-cache-tracking")]
                    match se.kind {
                        SchedulerEventKind::Dispatch { owner, .. }
                        | SchedulerEventKind::Return { owner, .. } => {
                            affected_stations.push(owner.bank);
                        }
                        SchedulerEventKind::DeliveryCleanup { demander } => {
                            // The cleanup clears the demander slot's
                            // reservation, which `StationCacheEntry`
                            // mirrors via `reserved_incoming` —
                            // symmetric to the Dispatch/Return
                            // dirty-tracking.
                            affected_stations.push(demander.bank);
                        }
                    }
                }
                #[cfg(feature = "client-cache-tracking")]
                if !affected_stations.is_empty() {
                    affected_stations.sort_unstable();
                    affected_stations.dedup();
                    segment.mark_slot_banks_dirty_batch(&affected_stations);
                }
            }
        }
    }

    fn post_core(&mut self, core: &Universe) {
        // Pre-increment tick N — constant across the whole hook (the
        // orchestrator's single trailing `advance_tick` runs after).
        // Used for the pickup-rebroadcast stamp: `Segment.current_tick`
        // is N+1 here (incremented inside the wave's `run()`), but the
        // rebroadcast must stamp the tick the withdraws applied at.
        let current_tick = core.current_tick();

        // -- drone post-gen: generate outgoing drone messages for the
        // next tick's drone phase — ONE parallel segment visit
        // (measured: the sequential walk was
        // ~48% of tick at 768 segments). The seam
        // (`Universe::for_each_segment_parallel`) owns the
        // segment→worker partition — the SAME one as the wave, so
        // segment X's post-gen runs on the OS thread whose L1/L2 just
        // ran its wave slot, with no addon-side binning to drift out
        // of sync.
        //
        // Disjointness: per-segment `Mutex<Segment>` +
        // `Mutex<SegmentSpatialState>` (visited segments are distinct
        // by the seam's exactly-once contract), and the shared addon
        // state captured below is read-only (`&self` captures in a
        // `Fn + Sync` closure). Per-segment outputs (drone_queues
        // pushes, `next_request_id` allocation) are segment-local, so
        // per-segment results are identical to the sequential order's;
        // wake-trace buckets sort before hashing, so cross-thread
        // append order is irrelevant. Lock order is uniform (segment
        // then spatial, as everywhere) ⇒ no deadlock surface. The
        // scheduler worker (NOT a pool worker) may still be computing
        // concurrently — it owns `DroneNetwork` state per the hand-off
        // contract; this visit touches only segment + segment-spatial
        // state. Mirrors run the same visit (a 1-worker pool
        // degenerates to today's sequential order).
        //
        // Deposit-bounce drain: every segment's transient
        // `deposit_bounces` log MUST be drained exactly once per tick
        // (the channel-ownership + empty-at-boundary contracts), on the
        // server AND on mirrors. The SERVER collects them into
        // `bounce_sink` for the post-barrier react below (it needs the
        // `active_flights` registry + every segment, which it only has
        // after the scheduler barrier); a mirror drains-and-discards
        // (`collect_bounces == false`) — it reacts to the wire
        // `BouncedRedeposit` op instead. Bounces are rare (only on a
        // mid-flight retype), so the `Mutex` is near-uncontended and only
        // locked when a segment actually bounced.
        let collect_bounces = !self.is_client_mirror;
        let bounce_sink: Mutex<Vec<(SegmentId, DepositBounce)>> = Mutex::new(Vec::new());
        // Withdraw-bounce sink (sibling of `bounce_sink`): the supplier
        // segments whose `PortWithdraw` bounced this tick. Only the correlation
        // is collected — the post-barrier react recovers the demander segment
        // from the flight row. Same server-collect / mirror-discard discipline.
        let withdraw_bounce_sink: Mutex<Vec<CoreCorrelationId>> = Mutex::new(Vec::new());
        {
            let _span = info_span!("segment_post_gen").entered();
            let bounce_sink = &bounce_sink;
            let withdraw_bounce_sink = &withdraw_bounce_sink;
            let segment_spatial = &self.segment_spatial;
            let transport_cost_registry = &self.transport_cost_registry;
            let network_config_ids = &self.network_config_ids;
            core.for_each_segment_parallel(&|seg_id, segment_mutex| {
                let mut segment = segment_mutex.lock().expect("segment lock poisoned");
                let mut spatial = segment_spatial
                    .get(&seg_id)
                    .expect("segment_spatial entry missing")
                    .lock()
                    .expect("spatial lock poisoned");
                // Take the wave's applied-withdraw log — the supplier
                // stations this tick withdrew from. The per-station
                // capacity rebuild that consumes it runs below, after
                // `port_power_parts_mut`: it re-snapshots each station
                // live (no captured values in the log), so it needs the
                // port + power borrows.
                let applied_port_withdraws = segment.take_applied_port_withdraws();
                // Drain this segment's deposit-bounce log (always —
                // the channel contract requires exactly one drain per tick
                // on every peer). The server stashes any bounces for the
                // post-barrier react; a mirror discards them.
                let deposit_bounces = segment.take_deposit_bounces();
                if collect_bounces && !deposit_bounces.is_empty() {
                    bounce_sink
                        .lock()
                        .expect("bounce sink poisoned")
                        .extend(deposit_bounces.into_iter().map(|b| (seg_id, b)));
                }
                // Drain this segment's withdraw-bounce log (same
                // once-per-tick / both-peers contract). Server stashes for the
                // post-barrier sweep react; a mirror discards (it applies the
                // wire `WithdrawBounceSweep` op instead).
                let withdraw_bounces = segment.take_withdraw_bounces();
                if collect_bounces && !withdraw_bounces.is_empty() {
                    withdraw_bounce_sink
                        .lock()
                        .expect("withdraw bounce sink poisoned")
                        .extend(withdraw_bounces);
                }
                // Drain the `Segment.port_observables` **tick-time**
                // wake channel. The commit-time half is
                // separate and drains synchronously inside
                // `commit_segment_batch_paired` from
                // `CommitResult.port_observables`; this drain does
                // not see commit-time pushes.
                //
                // Apply station wakes onto the spatial-owned
                // `is_awake` BEFORE `generate_demand_requests` reads
                // it. The `take_port_observables()` accessor's
                // mem::take semantics release the `&mut segment`
                // field borrow so the subsequent
                // `segment.port_power_parts_mut()` can acquire its
                // multi-field borrow. The wake's
                // `wake_trace::record_immediate(WakeKind::Station,
                // idx)` lands in the ambient tick bucket the
                // orchestrator stamped at tick start (the bucket
                // sorts before hashing — append order across
                // workers is irrelevant).
                let observables = segment.take_port_observables();
                for obs in observables {
                    spatial.station_index_mut().wake(obs.port.port.bank);
                }
                let (port, power, id, ctick) = segment.port_power_parts_mut();
                // Re-advertise the capacity of every supplier station this
                // tick's wave withdrew from, re-snapshotting live via the
                // same `broadcast_station_capacity` join the periodic uses
                // (post-wave, post-Dispatch read point — Dispatch applied
                // in `pre_core`). Stamps `current_tick` (N), NOT the
                // segment's `ctick` (N+1 post-wave): the rebroadcast must
                // carry the tick the withdraws applied at, exactly as
                // before this producer was unified onto the shared join.
                // Runs before the periodic so its `will_broadcast_this_tick`
                // skip-opt sees the un-decremented countdown.
                crate::segment_spatial_state::rebuild_pickup_broadcasts(
                    port,
                    &mut spatial,
                    id,
                    current_tick,
                    &*power,
                    &applied_port_withdraws,
                );
                crate::segment_spatial_state::generate_demand_requests(
                    port,
                    &mut spatial,
                    id,
                    ctick,
                    &*power,
                    transport_cost_registry,
                    network_config_ids,
                );
                crate::segment_spatial_state::maybe_broadcast_capacity_updates(
                    port,
                    &mut spatial,
                    id,
                    ctick,
                    &*power,
                );
                // Conservation invariant `available + in_flight ==
                // drone_count`: spatial owns both halves of the
                // data; `is_alive` stays core-authoritative and gets
                // passed in. `#[cfg(feature = "sanity-check")]`
                // gated inside the method ⇒ zero release cost.
                spatial
                    .station_index()
                    .sanity_check_against_is_alive(port.slot_banks().is_alive_bitmap());
            });
        }

        // ---- Capacity-bookkeeping + buffer swap (post-core,
        // post-demand-gen). Reads `core.current_tick() == N`
        // pre-increment; pulls `get_outgoing_capacity()` (written by
        // this tick's demand-gen above) and `swap_buffers()` so the
        // next tick's `collect` observes them — the data dependency
        // that pins this half after demand-gen, while the
        // enqueue half runs pre-core. (The orchestrator's single
        // trailing `core.advance_tick()` runs strictly after this
        // sync.)
        self.sync_capacity_and_swap(core);

        // ---- Pipeline barrier (the post_core tail, after the
        // swap): block on the worker's completion of this tick's job (a
        // channel recv — the persistent worker thread parks for the
        // next job) and stash the decided outputs in `pending_outputs`
        // for the next tick's `pre_core` enqueue. The worker therefore
        // never RUNS between ticks — no contention with the
        // between-tick mutation-ingress window (`consume_structural` →
        // `cleanup_drone_network_for_removed_station` mutates
        // `DroneNetwork` at commit time), and a between-tick save never
        // has an in-flight job to serialize. No-op on client mirrors
        // (no hand-off happened).
        self.recv_scheduler_outputs();

        // ---- deposit-bounce react (server only). Run AFTER the
        // scheduler barrier so the server has exclusive access to its
        // `active_flights` registry and every segment (the worker is
        // parked). For each cross-item deposit bounce drained above:
        // PUSH original → carry-home redirect (local enqueue + a
        // `BouncedRedeposit` op for owner-world peers); PULL / re-bounce /
        // missing-flight → an observational `CargoDropped`. `current_tick`
        // is the decide tick N; the redirect future-stamps `>= N + 1`.
        // A mirror never reaches here (`collect_bounces == false` left the
        // sink empty); it applies the wire op in its drone-outputs ingest.
        if collect_bounces {
            // Partition the withdraw-bounce log by ownership BEFORE the
            // logistics `active_flights` lookup: a
            // correlation owned by a live construction flight's material
            // lines is a **pickup bounce** (construction react below);
            // everything else falls through to logistics unchanged, whose
            // unknown-flight assert therefore now means unknown-to-BOTH
            // consumers. The deposit-bounce log needs no partition: a
            // construction deposit-back re-bounce's lines were cleared at
            // its compose, so it takes the logistics unknown-flight arm —
            // the identical one-hop observational `CargoDropped`, keyed on
            // the same (material-station) bounce site.
            let withdraw_bounces = withdraw_bounce_sink
                .into_inner()
                .expect("withdraw bounce sink poisoned");
            let (construction_pickup_bounces, logistics_withdraw_bounces): (Vec<_>, Vec<_>) =
                withdraw_bounces
                    .into_iter()
                    .partition(|c| self.construction.find_material_flight(*c).is_some());
            // Always call the reacts (they ASSIGN the per-tick scratch
            // buffers, like `last_construction_outputs`), so those hold
            // only this tick's decisions — empty on a no-bounce tick — and
            // never cross a tick boundary even if the server skipped a
            // drain.
            let bounces = bounce_sink.into_inner().expect("bounce sink poisoned");
            self.react_to_deposit_bounces(core, current_tick, bounces);
            // Sweep the paired deposit of every supplier-side withdraw
            // bounce (assigns `last_withdraw_sweeps`, empty on a no-bounce tick).
            self.react_to_withdraw_bounces(core, logistics_withdraw_bounces);
            // The dispatch-material step for THIS tick's construction
            // dispatches, then the pickup-bounce abort react. Order is
            // load-bearing three ways (each mirrors the client's
            // pre-run-drone-ingest / post-run-construction-ingest split so
            // shared `(segment, tick)` effect buckets fill in the same
            // order on every peer): logistics redirects before pickups,
            // pickups before abort deposit-backs.
            self.run_dispatch_material_effects(core);
            self.react_to_construction_pickup_bounces(
                core,
                current_tick,
                construction_pickup_bounces,
            );
        }
    }
}
