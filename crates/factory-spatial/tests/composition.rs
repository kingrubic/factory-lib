//! factory-spatial Step 6a-ii — the composition orchestrator proof.
//!
//! Executable evidence that `factory_spatial::composition::{Addon,
//! CompositionDriver}` is a *functional, modular, externally-extensible*
//! architecture (the resolved Step-6 problem statement). A second,
//! **test-only** `Addon` (`ProbeAddon`) is composed under one
//! `CompositionDriver` alongside the production drone addon
//! (`SpatialSim`) and the contract is asserted:
//!
//! 1. **Phase order + single trailing advance** — every addon's two
//!    hooks fire in `pre_core → post_core` order (the addon seam was
//!    collapsed 4 hooks → 2 at #128), `core.current_tick()` is constant
//!    within a driver tick and increments by exactly 1 across ticks (⇒
//!    exactly one trailing `advance_tick`, after all addons).
//! 2. **Addon isolation + `take_outputs` recovery** — the proven 1s:2d
//!    drone scenario run under `[SpatialSim, ProbeAddon]` produces a
//!    byte-identical `state_hash` trajectory **and** identical per-tick
//!    `NetworkOutputs` (recovered via `SpatialSim::take_outputs()`) vs.
//!    the drone-only `SpatialSim::tick` path — composition does not
//!    perturb the existing addon, and `take_outputs()` is the faithful
//!    recovery surface for direct `CompositionDriver` composition.
//! 3. **Cross-addon ordering** — with `[A, B]` every phase runs A's
//!    hook before B's (deterministic slice/registration order).
//! 4. **Negative control** — `[ProbeAddon]` alone still advances
//!    `core.current_tick()` by 1/tick and fires both hooks: the
//!    orchestrator is genuinely addon-agnostic.
//!
//! `ProbeAddon` is **purely observational** (no core mutation): that
//! keeps the isolation comparison airtight (it must not perturb the
//! drone scenario, so the byte-identical `state_hash` trajectory is a
//! real proof). The production proof that an `Addon` can *drive* core
//! through the public seams / mutation API is `SpatialSim` itself — it
//! *is* an `Addon` doing exactly that, byte-identically, under the full
//! gate (Step 6a-i). This test is **additive**: it drives the generic
//! `CompositionDriver` API, never the parity-pinned `SpatialSim::tick`
//! goldens.

#[path = "common/mod.rs"]
mod common;

use factory_types::StationGeneration;
use std::cell::{Cell, RefCell};
use std::rc::Rc;

use common::{
    TEST_CFG, add_power_network_in, build_drone_demander_segment, build_drone_supplier_segment,
};
use factory_core::drone::{CoreEffect, CorePort, EnqueuedEffect, StationConfig, StationSlotConfig};
use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::TombstonedArrays;
use factory_core::utils::builders::SegmentBuilder;
use factory_core::world::Universe;
use factory_core::world::mutation::{SegmentMutationBatch, StationSpec};
use factory_spatial::SpatialSim;
use factory_spatial::composition::{Addon, CompositionDriver};
use factory_spatial::segment_spatial_state::{SchedulerApplyEvent, SchedulerEventKind};
use factory_spatial_types::{DroneModeConfig, GlobalPosition, WorldCoords};
use factory_types::{
    DroneNetworkId, ItemType, PortId, Power, RequestId, SegmentId, SlotLimitConfigId, StationId,
    StationSlotId, Ticks,
};

const ITEM: ItemType = 1;
const SUPPLIER_GEN_POWER: Power = 500;
const DEMANDER_GEN_POWER: Power = 500;
const SUPPLIER_INITIAL_ITEMS: u16 = 50;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    PreCore,
    PostCore,
}

#[derive(Clone, Copy, Debug)]
struct Event {
    addon: u32,
    phase: Phase,
    tick: Ticks,
    seq: u64,
}

/// Pure-observational test-only [`Addon`]: records `(addon-id, phase,
/// tick, global-seq)` for every hook into a shared log. Performs **no**
/// core mutation (see the module doc).
struct ProbeAddon {
    id: u32,
    log: Rc<RefCell<Vec<Event>>>,
    seq: Rc<Cell<u64>>,
}

impl ProbeAddon {
    fn new(id: u32, log: &Rc<RefCell<Vec<Event>>>, seq: &Rc<Cell<u64>>) -> Self {
        Self {
            id,
            log: Rc::clone(log),
            seq: Rc::clone(seq),
        }
    }

    fn record(&self, phase: Phase, core: &Universe) {
        let s = self.seq.get();
        self.seq.set(s + 1);
        self.log.borrow_mut().push(Event {
            addon: self.id,
            phase,
            tick: core.current_tick(),
            seq: s,
        });
    }
}

impl Addon for ProbeAddon {
    fn pre_core(&mut self, core: &Universe) {
        self.record(Phase::PreCore, core);
    }
    fn post_core(&mut self, core: &Universe) {
        self.record(Phase::PostCore, core);
    }
}

/// The proven 1-supplier : 2-demander single-drone-network topology,
/// rebuilt with only public `tests/common` builders + the `SpatialSim`
/// public API — the same fixture the parity `baseline_1s2d_sequential`
/// scenario uses (sequential). Construction is deterministic, so two
/// independent calls yield identical universes.
fn build_drone_universe() -> (Universe, SpatialSim) {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(WorldCoords::default());
    let cfg = TEST_CFG;
    let _ = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let (power_node_supplier, power_net_supplier) =
        add_power_network_in(&mut universe, world, SUPPLIER_GEN_POWER);
    let (_node_a, power_net_a) = add_power_network_in(&mut universe, world, DEMANDER_GEN_POWER);
    let (_node_b, power_net_b) = add_power_network_in(&mut universe, world, DEMANDER_GEN_POWER);

    let drone_net = spatial.add_drone_network();

    build_drone_supplier_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(0, 0),
        power_node_supplier,
        power_net_supplier,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(0, 0),
        SUPPLIER_INITIAL_ITEMS,
        cfg,
    );

    build_drone_demander_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(1, 0),
        power_net_a,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(30, 0),
        cfg,
    );

    build_drone_demander_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(2, 0),
        power_net_b,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(-30, 0),
        cfg,
    );

    (universe, spatial)
}

/// Assertion 1 — phase order within a tick + a single trailing
/// `advance_tick` across ticks.
#[test]
fn composition_phase_order_and_single_advance() {
    const K: u32 = 24;
    let (mut universe, mut spatial) = build_drone_universe();
    let log = Rc::new(RefCell::new(Vec::new()));
    let seq = Rc::new(Cell::new(0u64));
    let mut probe = ProbeAddon::new(0, &log, &seq);

    let start = universe.current_tick();
    for _ in 0..K {
        CompositionDriver::run(
            &mut universe,
            &mut [&mut spatial as &mut dyn Addon, &mut probe as &mut dyn Addon],
        );
    }
    assert_eq!(
        universe.current_tick(),
        start + K,
        "exactly one trailing advance_tick per CompositionDriver::run",
    );

    let log = log.borrow();
    assert_eq!(log.len() as u32, K * 2, "2 probe hooks per driver tick");
    let expected = [Phase::PreCore, Phase::PostCore];
    for (g, group) in log.chunks(2).enumerate() {
        let tick = start + g as u32;
        for (i, ev) in group.iter().enumerate() {
            assert_eq!(ev.phase, expected[i], "phase order within tick {tick}");
            assert_eq!(
                ev.tick, tick,
                "core.current_tick() constant within a driver tick (no mid-tick advance)",
            );
        }
    }
    for w in log.windows(2) {
        assert_eq!(
            w[1].seq,
            w[0].seq + 1,
            "hooks fire in a single strict order"
        );
    }
}

/// Assertion 2 — addon isolation (composition does not perturb the
/// drone addon) + `take_outputs()` faithfully recovers the drone-only
/// `NetworkOutputs` under direct `CompositionDriver` composition.
#[test]
fn composition_addon_isolation_and_take_outputs_recovery() {
    const K: u32 = 220;

    // Drone-only reference path (the preserved `SpatialSim::tick`).
    let (mut u_a, mut s_a) = build_drone_universe();
    let mut hash_a = Vec::with_capacity(K as usize);
    let mut out_a = Vec::with_capacity(K as usize);
    for _ in 0..K {
        out_a.push(s_a.tick(&mut u_a));
        hash_a.push(s_a.state_hash(&u_a));
    }

    // Composed path: SpatialSim + a pure-observational probe, outputs
    // recovered via take_outputs().
    let (mut u_b, mut s_b) = build_drone_universe();
    let log = Rc::new(RefCell::new(Vec::new()));
    let seq = Rc::new(Cell::new(0u64));
    let mut probe = ProbeAddon::new(0, &log, &seq);
    let mut hash_b = Vec::with_capacity(K as usize);
    let mut out_b = Vec::with_capacity(K as usize);
    for _ in 0..K {
        CompositionDriver::run(
            &mut u_b,
            &mut [&mut s_b as &mut dyn Addon, &mut probe as &mut dyn Addon],
        );
        out_b.push(s_b.take_outputs());
        hash_b.push(s_b.state_hash(&u_b));
    }

    assert_eq!(
        hash_a, hash_b,
        "composition must not perturb the drone addon (state_hash trajectory byte-identical)",
    );
    // Full structural equality — every field of every per-tick
    // `NetworkOutputs` (the wire payload), not a length projection
    // (GH #150 review: equal lengths could mask differing payloads
    // that equal state hashes don't constrain).
    assert_eq!(
        out_a, out_b,
        "take_outputs() recovers the same per-tick NetworkOutputs as the drone-only tick()",
    );
    // Teeth: the scenario actually exercised flights, so the equality
    // above is non-vacuous.
    assert!(
        out_a.iter().any(|o| !o.flights.is_empty()),
        "scenario must dispatch flights for the recovery assertion to be meaningful",
    );
}

/// Assertion 3 — at every phase, addon A's hook precedes addon B's
/// (deterministic slice/registration order), tick shared.
#[test]
fn composition_cross_addon_ordering() {
    const K: u32 = 8;
    let mut universe = Universe::new_sequential();
    let log = Rc::new(RefCell::new(Vec::new()));
    let seq = Rc::new(Cell::new(0u64));
    let mut a = ProbeAddon::new(0, &log, &seq);
    let mut b = ProbeAddon::new(1, &log, &seq);

    for _ in 0..K {
        CompositionDriver::run(
            &mut universe,
            &mut [&mut a as &mut dyn Addon, &mut b as &mut dyn Addon],
        );
    }

    let log = log.borrow();
    assert_eq!(log.len() as u32, K * 2 * 2, "2 addons × 2 hooks × K ticks");
    // The flattened order must be, per tick:
    // (0,PreCore)(1,PreCore)(0,PostCore)(1,PostCore)
    let phase_cycle = [Phase::PreCore, Phase::PostCore];
    for (i, ev) in log.iter().enumerate() {
        let expected_addon = (i % 2) as u32;
        let phase = phase_cycle[(i / 2) % 2];
        assert_eq!(
            ev.addon, expected_addon,
            "addon A precedes B at every phase"
        );
        assert_eq!(ev.phase, phase, "phase order preserved across both addons");
        assert_eq!(ev.seq, i as u64, "single global ordering across addons");
    }
}

/// Assertion 4 — negative control: `[ProbeAddon]` alone (no drone
/// addon) still advances `core.current_tick()` by exactly 1/tick and
/// fires both hooks. The orchestrator is addon-agnostic.
#[test]
fn composition_negative_control_probe_only_advances_core() {
    const K: u32 = 16;
    let mut universe = Universe::new_sequential();
    let log = Rc::new(RefCell::new(Vec::new()));
    let seq = Rc::new(Cell::new(0u64));
    let mut probe = ProbeAddon::new(0, &log, &seq);

    let start = universe.current_tick();
    for _ in 0..K {
        CompositionDriver::run(&mut universe, &mut [&mut probe as &mut dyn Addon]);
    }

    assert_eq!(
        universe.current_tick(),
        start + K,
        "orchestrator drives the single trailing advance_tick with no drone addon present",
    );
    let log = log.borrow();
    assert_eq!(log.len() as u32, K * 2, "both hooks fire each tick");
    let expected = [Phase::PreCore, Phase::PostCore];
    for (i, ev) in log.iter().enumerate() {
        assert_eq!(ev.phase, expected[i % 2]);
        assert_eq!(ev.tick, start + (i as u32 / 2));
    }
}

/// GH #156 — the scheduler worker is joined inside `post_core` (the
/// pipeline barrier), so when `CompositionDriver::run` returns the
/// addon is quiescent: the between-tick capture surfaces
/// (`state_hash` / `spatial_snapshot` / save) see the COMPLETE
/// pipeline state, including the decided-but-not-yet-enqueued
/// `pending_scheduler_outputs`, and no worker mutates `DroneNetwork`
/// state after the hook returns. Pinned by hashing immediately after
/// `run`, sleeping, and hashing again — an unjoined worker mutating
/// network state between the two reads would diverge them — plus a
/// between-tick save round-trip every tick (the snapshot would assert
/// or lose pipeline state if the worker were still in flight).
#[test]
fn composition_worker_joined_and_state_quiescent_after_run() {
    let (mut universe, mut spatial) = build_drone_universe();
    for _ in 0..30 {
        CompositionDriver::run(&mut universe, &mut [&mut spatial as &mut dyn Addon]);
        // Structural quiescence: the pipeline barrier ran (the hand-off
        // assert would fire next tick otherwise) — not a timing
        // heuristic, the invariant itself.
        assert!(
            !spatial.scheduler_job_in_flight(),
            "post_core's barrier must join the worker before run() returns"
        );
        // `last_outputs` is non-projected scratch: draining it must not
        // move the hash (MF2 — excluded from spatial_snapshot by
        // construction).
        let h0 = spatial.state_hash(&universe);
        let _ = spatial.take_outputs();
        let h1 = spatial.state_hash(&universe);
        assert_eq!(
            h0, h1,
            "take_outputs() must not affect state_hash (last_outputs is non-projected scratch)"
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
        let h2 = spatial.state_hash(&universe);
        assert_eq!(
            h1, h2,
            "spatial state mutated after run() returned — worker not joined?"
        );
        let bytes = spatial.to_save_bytes(&universe).expect("between-tick save");
        let (r_universe, r_spatial) = SpatialSim::from_save_bytes(&bytes).expect("load");
        assert_eq!(
            r_spatial.state_hash(&r_universe),
            h1,
            "between-tick save round-trip must capture the full pipeline state"
        );
    }
}

/// Test-only [`Addon`] that pushes one `EnqueuedEffect` to a known
/// `(segment, tick)` during `pre_core`, tagged by `marker`. Closes the
/// `closed-core-boundary.md` §5 chain from "hooks fire in addon slice
/// order" to "the per-segment apply queue ends up in addon-slice push
/// order" — the property that obviated the `AddonIndex` discriminator
/// proposed by the (wontfix) sibling issue #110.
struct EnqueuingAddon {
    segment: SegmentId,
    marker: u32,
    push_at_tick: Ticks,
}

impl Addon for EnqueuingAddon {
    fn pre_core(&mut self, core: &Universe) {
        let seg_arc = core.segment_arc(self.segment).expect("segment exists");
        let mut seg = seg_arc.lock().expect("segment lock poisoned");
        let port = seg.port_state_mut();
        port.enqueue_effect(
            self.push_at_tick,
            EnqueuedEffect {
                // `RequestId.sequence == marker` is the per-addon
                // fingerprint we read back from the drained queue.
                correlation: RequestId::new(0, 0, self.marker),
                effect: CoreEffect::PortDeposit {
                    port: CorePort {
                        segment: self.segment,
                        port: PortId {
                            station: StationId::NONE,
                            slot: StationSlotId(0),
                        },
                    },
                    // #119: stamp value doesn't matter for this test
                    // (qty=0; the apply skip on station=NONE / gen mismatch
                    // produces the same observable as the gated apply).
                    // The test fingerprints the queue via `correlation`,
                    // not slot mutation.
                    station_generation: StationGeneration::ZERO,
                    item: 0,
                    qty: 0,
                },
            },
        );
    }
    fn post_core(&mut self, _core: &Universe) {}
}

fn drain_markers_at(universe: &Universe, segment: SegmentId, tick: Ticks) -> Vec<u32> {
    // GH #157: core's wave drained the current tick's key during the
    // driver run, incrementing the per-segment #121 drain counter.
    // This helper models a BETWEEN-TICK embedder drain of a far-future
    // key — reset the counters first (exactly what the next driver
    // tick would do); the counter guards TICK-TIME double drains.
    universe.reset_per_tick_segment_drain_counters();
    let seg_arc = universe.segment_arc(segment).expect("segment exists");
    let mut seg = seg_arc.lock().expect("segment lock poisoned");
    seg.port_state_mut()
        .drain_effects_at(tick)
        .into_iter()
        .map(|ee| ee.correlation.sequence)
        .collect()
}

/// Assertion 5 — within-`Vec` push order on the per-segment apply queue
/// tracks addon slice order.
///
/// `composition_cross_addon_ordering` proves orchestrator hook order
/// (`addon[0].pre_core` before `addon[1].pre_core`). This test closes
/// the chain to the queue: when N addons each push one
/// [`EnqueuedEffect`] to the same `(segment, tick)` during `pre_core`,
/// `drain_effects_at` returns them in addon-slice order — **and the
/// order flips when the
/// slice flips**, ruling out any incidental same-order coincidence. This
/// is the executable teeth behind
/// [`closed-core-boundary.md`](../../../docs/claude/closed-core-boundary.md)
/// §5's "cross-consumer determinism falls out of the orchestrator's
/// fixed Addon order + `Vec::push`, no queue-level discriminator
/// needed" — the property that obviated the (wontfix) issue #110
/// `AddonIndex` proposal.
///
/// The test runs **without** [`SpatialSim`] in the slice so nothing
/// drains the queue at `current_tick`; the pushes land at a far-future
/// tick that the test drains manually after each driver run.
#[test]
fn composition_push_order_matches_addon_slice_order() {
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(WorldCoords::default());
    let segment_id = universe
        .add_segment(world, SegmentBuilder::new().build())
        .expect("add empty segment");

    // [A, B] — expect drain order [A, B].
    let target_tick_ab = universe.current_tick() + 1000;
    let mut a = EnqueuingAddon {
        segment: segment_id,
        marker: 1,
        push_at_tick: target_tick_ab,
    };
    let mut b = EnqueuingAddon {
        segment: segment_id,
        marker: 2,
        push_at_tick: target_tick_ab,
    };
    CompositionDriver::run(
        &mut universe,
        &mut [&mut a as &mut dyn Addon, &mut b as &mut dyn Addon],
    );
    assert_eq!(
        drain_markers_at(&universe, segment_id, target_tick_ab),
        vec![1, 2],
        "[A, B] slice ⇒ A pushes first ⇒ drain order [A, B]",
    );

    // [B, A] — expect drain order [B, A]. The flip is what makes this
    // test load-bearing: without orchestrator-driven ordering, drain
    // order would be invariant under slice permutation.
    let target_tick_ba = universe.current_tick() + 1000;
    let mut a = EnqueuingAddon {
        segment: segment_id,
        marker: 1,
        push_at_tick: target_tick_ba,
    };
    let mut b = EnqueuingAddon {
        segment: segment_id,
        marker: 2,
        push_at_tick: target_tick_ba,
    };
    CompositionDriver::run(
        &mut universe,
        &mut [&mut b as &mut dyn Addon, &mut a as &mut dyn Addon],
    );
    assert_eq!(
        drain_markers_at(&universe, segment_id, target_tick_ba),
        vec![2, 1],
        "[B, A] slice ⇒ B pushes first ⇒ drain order [B, A]",
    );
}

// =============================================================================
// D3 post-Phase-7 review — `structural_log` channel-ownership runtime
// enforcement.
// =============================================================================
//
// The tick-level `Universe::drain_structural_log` channel is
// debug-asserted to a single drain per orchestrator tick. Pre-#128 the
// four-hook trait gave `reconcile` a `&mut Universe`, so the contract
// guarded a composition addon draining the channel in its hook.
// **Post-#128 the two hooks take `&Universe`, so no addon CAN drain the
// tick-level channel in-hook — it is compile-time enforced** (an
// `&Universe` hook cannot call the `&mut self` drain). Production drains
// it per-commit inside `SpatialSim::commit_segment_batch_paired` (via
// the `_per_commit` bypass variant, which does not touch the counter).
// The runtime debug-assert therefore now guards a DIRECT `&mut Universe`
// caller (e.g. an embedder) that drains the tick-level channel more than
// once between the orchestrator's per-tick
// `reset_per_tick_drain_counters` — so this regression drives the
// channel directly rather than through an addon.

#[test]
fn solitary_structural_drain_is_allowed() {
    // A single tick-time drain per tick never trips the contract, and
    // the per-tick reset clears the counter so the next tick's drain is
    // also allowed. Models the orchestrator's tick-start reset + one
    // drain, repeated across two ticks.
    let mut universe = Universe::new_sequential();
    universe.add_world(WorldCoords::default());
    for _ in 0..2 {
        universe.reset_per_tick_drain_counters();
        assert_eq!(
            universe.drain_structural_log().len(),
            0,
            "no structural events were produced (no structural mutations)"
        );
    }
}

#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "channel-ownership contract violated")]
fn two_structural_drains_in_one_tick_trip_assert() {
    // Two tick-time drains of `structural_log` between resets MUST trip
    // the D3 channel-ownership debug-assert. Post-#128 the `Addon` hooks
    // are `&Universe`, so this can no longer arise from composing two
    // draining addons — it models a direct `&mut Universe` caller
    // (embedder) draining the tick-level channel twice in one tick.
    let mut universe = Universe::new_sequential();
    universe.add_world(WorldCoords::default());
    universe.reset_per_tick_drain_counters();
    let _ = universe.drain_structural_log();
    let _ = universe.drain_structural_log();
}

// =============================================================================
// Post-#118 review #121 footgun-2 — per-segment channel-ownership
// runtime enforcement.
// =============================================================================
//
// Same shape as the D3 tests above, but for the four per-segment
// drain channels:
//   * `SegmentPortState::drain_effects_at` — **core-owned** as of
//     GH #157: the sole tick-time drainer is the wave-head
//     `Segment::apply_due_port_effects`; ANY addon tick-time drain is
//     the second call and trips the assert (see
//     `addon_draining_effects_trips_assert_core_owns_channel`).
//   * `Segment::take_port_observables` — addon-drained (`post_core`).
//   * `Segment::take_applied_port_withdraws` — addon-drained
//     (`post_core`, GH #157).
//   * `SegmentSpatialState::drain_scheduler_events_at` — addon-drained
//     (`pre_core`).
//
// A second tick-time drain on any channel silently yields an empty
// `Vec` without the guard; the counters `debug_assert!` (debug-only,
// release builds compile to no-ops). Reset per tick by
// `Universe::reset_per_tick_segment_drain_counters` +
// `SpatialSim::reset_segment_spatial_drain_counters` (driven from
// `CompositionDriver::run` + `SpatialSim::pre_core` respectively).

/// Test-only addon that drains `port.drain_effects_at(current_tick)`
/// on every segment from its `pre_core` hook. GH #157: core owns this
/// channel (the wave-head apply is the sole legal drainer), so even a
/// SINGLE instance of this addon trips the per-segment debug-assert —
/// at the wave drain, which finds the counter already incremented.
struct EffectsDrainingAddon;
impl Addon for EffectsDrainingAddon {
    fn pre_core(&mut self, core: &Universe) {
        let ctick = core.current_tick();
        for (_, seg_arc) in core.all_segments_with_ids() {
            let mut seg = seg_arc.lock().expect("segment lock poisoned");
            let _ = seg.port_state_mut().drain_effects_at(ctick);
        }
    }
    fn post_core(&mut self, _core: &Universe) {}
}

/// Test-only addon that drains `take_port_observables` on every
/// segment from its `post_core` hook.
struct PortObservablesDrainingAddon;
impl Addon for PortObservablesDrainingAddon {
    fn pre_core(&mut self, _core: &Universe) {}
    fn post_core(&mut self, core: &Universe) {
        for (_, seg_arc) in core.all_segments_with_ids() {
            let mut seg = seg_arc.lock().expect("segment lock poisoned");
            let _ = seg.take_port_observables();
        }
    }
}

/// Test-only addon that drains `take_applied_port_withdraws` on every
/// segment from its `post_core` hook (the GH #157 observation channel
/// `SpatialSim::post_core` consumes in production).
struct AppliedWithdrawsDrainingAddon;
impl Addon for AppliedWithdrawsDrainingAddon {
    fn pre_core(&mut self, _core: &Universe) {}
    fn post_core(&mut self, core: &Universe) {
        for (_, seg_arc) in core.all_segments_with_ids() {
            let mut seg = seg_arc.lock().expect("segment lock poisoned");
            let _ = seg.take_applied_port_withdraws();
        }
    }
}

#[test]
fn solitary_per_segment_drains_reset_between_ticks() {
    // The single-drainer observation addons run two ticks in a row;
    // the per-tick reset (driven from `CompositionDriver::run` /
    // `SpatialSim::pre_core`) must clear the per-segment counters so
    // the second tick's drain stays under the contract. (No
    // `EffectsDrainingAddon` here — GH #157 made core the effect-queue
    // drainer, so any tick-time addon drain on that channel trips.)
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(WorldCoords::default());
    let _ = universe
        .add_segment(world, SegmentBuilder::new().build())
        .expect("add segment");
    let mut observables = PortObservablesDrainingAddon;
    let mut applied = AppliedWithdrawsDrainingAddon;
    CompositionDriver::run(
        &mut universe,
        &mut [
            &mut observables as &mut dyn Addon,
            &mut applied as &mut dyn Addon,
        ],
    );
    CompositionDriver::run(
        &mut universe,
        &mut [
            &mut observables as &mut dyn Addon,
            &mut applied as &mut dyn Addon,
        ],
    );
}

#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "channel-ownership contract violated")]
fn addon_draining_effects_trips_assert_core_owns_channel() {
    // GH #157: core owns the effect-queue drain (the wave-head
    // `Segment::apply_due_port_effects`). A SINGLE addon draining the
    // channel tick-time makes the wave drain the second call — the
    // per-segment channel-ownership debug-assert trips inside the
    // wave. Addons are pure producers on this channel.
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(WorldCoords::default());
    let _ = universe
        .add_segment(world, SegmentBuilder::new().build())
        .expect("add segment");
    let mut a = EffectsDrainingAddon;
    CompositionDriver::run(&mut universe, &mut [&mut a as &mut dyn Addon]);
}

#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "channel-ownership contract violated")]
fn two_addons_both_draining_applied_withdraws_trips_assert() {
    // Two tick-time draining addons on the GH #157 applied-withdraw
    // observation channel: the second drain in the same orchestrator
    // tick MUST trip the per-segment channel-ownership debug-assert
    // (#121 pattern).
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(WorldCoords::default());
    let _ = universe
        .add_segment(world, SegmentBuilder::new().build())
        .expect("add segment");
    let mut a = AppliedWithdrawsDrainingAddon;
    let mut b = AppliedWithdrawsDrainingAddon;
    CompositionDriver::run(
        &mut universe,
        &mut [&mut a as &mut dyn Addon, &mut b as &mut dyn Addon],
    );
}

#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "channel-ownership contract violated")]
fn two_addons_both_draining_port_observables_trips_assert() {
    // Two tick-time draining addons on the same channel: the second
    // drain in the same orchestrator tick MUST trip the per-segment
    // channel-ownership debug-assert (post-#118 review #121
    // footgun-2).
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(WorldCoords::default());
    let _ = universe
        .add_segment(world, SegmentBuilder::new().build())
        .expect("add segment");
    let mut a = PortObservablesDrainingAddon;
    let mut b = PortObservablesDrainingAddon;
    CompositionDriver::run(
        &mut universe,
        &mut [&mut a as &mut dyn Addon, &mut b as &mut dyn Addon],
    );
}

// =============================================================================
// Post-#118 review #121 footgun-1 — substrate `PortDeposit` namespace
// isolation: a second composition addon's colliding-correlation
// `PortDeposit` MUST NOT touch the drone's `pending_requests`.
// =============================================================================
//
// Pre-fix `apply_core_effect`'s `PortDeposit` arm did
// `spatial.pending_requests.remove(&ee.correlation)` unconditionally,
// which silently corrupted the drone's reservation ledger if a second
// addon emitted a `PortDeposit` with a colliding correlation. The fix
// relocates the cleanup to a drone-private `SchedulerEventKind::DeliveryCleanup`
// event on `scheduler_apply_queue` (drone enum, drone-owned queue).
//
// This regression test composes the production `SpatialSim` with a
// test-only addon that DELIBERATELY enqueues a substrate `PortDeposit`
// with a correlation matching a live drone `pending_requests` entry,
// then asserts the drone's pending is INTACT post-fix.

/// Test-only addon that enqueues a single substrate `PortDeposit` on
/// `target_port` at `target_tick`, with the supplied `correlation` and
/// `qty`. `target_port` is set to the demander's real `(station, slot)`
/// captured from the live `pending_requests` entry. The #121 tests use
/// `qty: 0` (`add_items` no-op — only the `pending_requests` side
/// effect matters); the GH #157 dissolution test uses `qty > 0` to
/// observe the application itself.
struct CollidingDepositAddon {
    target_port: CorePort,
    target_tick: Ticks,
    correlation: RequestId,
    qty: u16,
    fired: bool,
}

impl Addon for CollidingDepositAddon {
    fn pre_core(&mut self, core: &Universe) {
        if self.fired {
            return;
        }
        let seg_arc = core
            .segment_arc(self.target_port.segment)
            .expect("segment exists");
        let mut seg = seg_arc.lock().expect("segment lock poisoned");
        let port = seg.port_state_mut();
        // #119: read the current generation under the held lock so the
        // stamp matches the slot we're enqueuing against. The test
        // exercises a colliding-correlation `PortDeposit` against a
        // live station — gen-stamping with the live value means apply
        // takes the deposit path (not the ABA skip path), and the
        // assertion that the drone's `pending_requests` is not touched
        // still holds (substrate `add_items` is namespace-agnostic).
        let station_generation = port
            .station_arrays()
            .generation(self.target_port.port.station.idx())
            .expect("target station is live");
        port.enqueue_effect(
            self.target_tick,
            EnqueuedEffect {
                correlation: self.correlation,
                effect: CoreEffect::PortDeposit {
                    port: self.target_port,
                    station_generation,
                    item: 0,
                    qty: self.qty,
                },
            },
        );
        self.fired = true;
    }
    fn post_core(&mut self, _core: &Universe) {}
}

/// Captures the first live pending-requests correlation across the
/// scenario's demander segments (1 and 2 in `build_drone_universe`).
/// Returns `(segment, correlation)`; panics if no pending is live yet.
fn first_pending_correlation(
    spatial: &SpatialSim,
    demander_segs: &[SegmentId],
) -> (SegmentId, RequestId) {
    for &seg_id in demander_segs {
        if let Some(mtx) = spatial.segment_spatial(seg_id) {
            let state = mtx.lock().expect("spatial lock poisoned");
            if let Some((corr, _)) = state.pending_requests().iter().next() {
                return (seg_id, *corr);
            }
        }
    }
    panic!("no live pending_requests on any demander segment");
}

#[test]
fn substrate_port_deposit_does_not_touch_drone_pending_requests() {
    let (mut universe, mut spatial) = build_drone_universe();

    // Warm up: run the drone scenario until a flight has committed
    // and the demander's `pending_requests` is non-empty. 16 ticks is
    // reliably inside that window for this fixture; the
    // `first_pending_correlation` expect below loud-fails (rather than
    // vacuously passing) if scheduler timing ever drifts past it.
    for _ in 0..16 {
        spatial.tick(&mut universe);
    }

    let demander_segs = [SegmentId::new(1, 0), SegmentId::new(2, 0)];
    let (demander_seg, victim_correlation) = first_pending_correlation(&spatial, &demander_segs);

    // Snapshot the victim's full pending entry so we can assert it
    // survives the colliding deposit.
    let pending_before = spatial
        .segment_spatial(demander_seg)
        .expect("segment_spatial entry present")
        .lock()
        .expect("spatial lock poisoned")
        .pending_requests()
        .get(&victim_correlation)
        .copied()
        .expect("victim correlation present at snapshot time");

    // Compose [CollidingDepositAddon, SpatialSim]. The addon enqueues
    // its colliding `PortDeposit` at the tick about to be processed
    // (== universe's current_tick), targeting the demander's real
    // `(station, slot)` captured from the live pending. Pre-fix the
    // cleanup keyed on `cp.port.station/slot` (the deposit's port), so
    // SAME-port collisions still corrupted `pending_requests` via the
    // destructive `.remove`. Post-fix the substrate seam is
    // namespace-agnostic ⇒ the cleanup doesn't run at all.
    //
    // GH #157: slice order no longer affects when the deposit applies —
    // core drains the effect queue at the wave head, after every
    // addon's `pre_core`, so a same-tick enqueue from EITHER slice
    // position is applied this tick (the dissolution is pinned by
    // `same_tick_deposit_applies_in_both_slice_orders` below). The
    // deposit is applied via the wave-head
    // `Segment::apply_due_port_effects` — the path whose pre-#121
    // inline `pending_requests.remove` this test guards.
    let next_tick = universe.current_tick();
    let mut collider = CollidingDepositAddon {
        target_port: CorePort {
            segment: demander_seg,
            port: PortId {
                station: pending_before.station_id,
                slot: pending_before.slot_id,
            },
        },
        target_tick: next_tick,
        correlation: victim_correlation,
        qty: 0,
        fired: false,
    };

    CompositionDriver::run(
        &mut universe,
        &mut [
            &mut collider as &mut dyn Addon,
            &mut spatial as &mut dyn Addon,
        ],
    );

    // Post-fix: the substrate `PortDeposit` arm no longer touches
    // `pending_requests`. The drone-private `DeliveryCleanup` events
    // ride `scheduler_apply_queue` (which `CollidingDepositAddon`
    // never writes to). So the victim's pending MUST be intact.
    let pending_after = spatial
        .segment_spatial(demander_seg)
        .expect("segment_spatial entry present")
        .lock()
        .expect("spatial lock poisoned")
        .pending_requests()
        .get(&victim_correlation)
        .copied();
    assert_eq!(
        pending_after,
        Some(pending_before),
        "post-#121 footgun-1: a colliding substrate `PortDeposit` from a \
         non-drone composition addon MUST NOT remove the drone's pending_requests \
         entry. Pre-fix the inline `pending_requests.remove(&ee.correlation)` \
         inside `apply_core_effect`'s `PortDeposit` arm destroyed it silently.",
    );
}

#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "channel-ownership contract violated")]
fn double_drain_scheduler_events_trips_assert() {
    // Direct double-drain of the addon-resident scheduler-event
    // channel (post-#118 review #121 footgun-2). The reset happens
    // inside `SpatialSim::pre_core` (the drone addon owns this
    // channel) — since `SpatialSim` is excluded here, no reset
    // happens, and a second drain trips the per-segment debug-assert.
    // Same shape as the two-addon tests above but driven directly,
    // because the spatial state lives on `SpatialSim` (no parallel
    // `EffectsDrainingAddon`-style helper without recreating
    // SpatialSim's per-segment iteration).
    let mut spatial = SpatialSim::new();
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(WorldCoords::default());
    let seg_id = {
        let (universe, spatial) = (&mut universe, &mut spatial);
        spatial
            .add_segment(universe, world, SegmentBuilder::new().build())
            .expect("add segment")
    };
    let state_mtx = spatial.segment_spatial(seg_id).expect("seeded");
    let mut state = state_mtx.lock().expect("spatial lock");
    let _ = state.drain_scheduler_events_at(0);
    let _ = state.drain_scheduler_events_at(0);
}

// =============================================================================
// #152 — stale-key debug-asserts on the tick-keyed apply queues.
// =============================================================================
//
// The tick-keyed drains remove exactly their own key (`BTreeMap::remove`),
// so an entry whose drain tick has already passed can never fire — it
// would sit in the (serialized) queue forever, identically on both
// lockstep peers, invisible to every other assert (the channel-ownership
// counters catch DOUBLE drains, not MISSED entries). The #152 stale-key
// debug-asserts turn that silent permanent leak into a deterministic
// panic on the next drain. GH #157 moved the substrate drain to the
// wave head, which DISSOLVED the historical hazard (a same-tick
// producer ordered after the draining addon — every `pre_core`
// enqueue now precedes the drain regardless of slice order; see
// `same_tick_enqueue_after_spatial_sim_is_applied`); the remaining
// canonical producer is a same-tick **`post_core`** enqueue (the wave
// drain for that tick has already run — `post_core` producers must
// future-stamp). Future-stamped producers stay order-independent
// (negative control below).

/// GH #157 dissolution pin (slice-order half): the pre-#157 hazard
/// body — a same-tick producer ordered AFTER `SpatialSim` — now runs
/// CLEAN. The push lands before the wave-head drain regardless of
/// slice order, the effect is applied (ABA-skipped here: the marker
/// targets `StationId::NONE`), and no stale key remains to trip the
/// next tick's drain. Pre-#157 this exact body tripped the
/// "stale effect_apply_queue entry" assert on the next drain.
#[test]
fn same_tick_enqueue_after_spatial_sim_leaves_no_stale_key() {
    let mut spatial = SpatialSim::new();
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(WorldCoords::default());
    let segment_id = spatial
        .add_segment(&mut universe, world, SegmentBuilder::new().build())
        .expect("add segment");

    // Each driver tick, `late` (slice-last, AFTER the historical
    // drainer) pushes at the CURRENT tick during its pre_core; the
    // wave-head drain at that tick picks it up the same tick — clean
    // on every iteration, no stale key, no panic. (Pre-#157 the first
    // push landed after SpatialSim's pre_core drain and the second
    // tick's drain panicked on the leaked key.)
    for _ in 0..2 {
        let mut late = EnqueuingAddon {
            segment: segment_id,
            marker: 1,
            push_at_tick: universe.current_tick(),
        };
        CompositionDriver::run(
            &mut universe,
            &mut [&mut spatial as &mut dyn Addon, &mut late as &mut dyn Addon],
        );
    }
}

/// Test-only addon that pushes one qty-0 `PortDeposit` at the CURRENT
/// tick from its `post_core` hook — the post-#157 stale-key producer
/// (the wave drain for this tick has already run; `post_core`
/// producers must future-stamp).
struct PostCoreSameTickEnqueuingAddon {
    segment: SegmentId,
    fired: bool,
}

impl Addon for PostCoreSameTickEnqueuingAddon {
    fn pre_core(&mut self, _core: &Universe) {}
    fn post_core(&mut self, core: &Universe) {
        if self.fired {
            return;
        }
        let seg_arc = core.segment_arc(self.segment).expect("segment exists");
        let mut seg = seg_arc.lock().expect("segment lock poisoned");
        seg.port_state_mut().enqueue_effect(
            core.current_tick(),
            EnqueuedEffect {
                correlation: RequestId::new(0, 0, 9),
                effect: CoreEffect::PortDeposit {
                    port: CorePort {
                        segment: self.segment,
                        port: PortId {
                            station: StationId::NONE,
                            slot: StationSlotId(0),
                        },
                    },
                    station_generation: StationGeneration::ZERO,
                    item: 0,
                    qty: 0,
                },
            },
        );
        self.fired = true;
    }
}

/// A same-tick `post_core` enqueue lands AFTER the wave drain for that
/// tick — the next tick's wave drain sees the stale key and panics
/// (debug builds). This is the in-wave apply contract's "post_core
/// producers must future-stamp" rule, runtime-backstopped per #152.
#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "stale effect_apply_queue entry before drain tick")]
fn post_core_same_tick_enqueue_trips_stale_key_assert() {
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(WorldCoords::default());
    let segment_id = universe
        .add_segment(world, SegmentBuilder::new().build())
        .expect("add segment");
    let mut late = PostCoreSameTickEnqueuingAddon {
        segment: segment_id,
        fired: false,
    };
    // Tick 1: post_core pushes at N after the wave drained N. Tick 2:
    // the wave drain at N+1 sees the stale key N and panics.
    for _ in 0..2 {
        CompositionDriver::run(&mut universe, &mut [&mut late as &mut dyn Addon]);
    }
}

/// Negative control — a FUTURE-stamped producer ordered after the
/// drainer is order-independent (the documented safe case): its entry
/// drains and applies on its own tick, and no stale-key assert fires.
#[test]
fn future_stamped_enqueue_after_drainer_is_order_independent() {
    let (mut universe, mut spatial) = build_drone_universe();

    // Warm up until a pending request is live so a REAL (station, slot)
    // can be targeted — the deposit then takes the gen-gated APPLY path
    // in the wave-head `apply_due_port_effects` (a sentinel station
    // would ABA-skip silently, exercising less of the path under test).
    for _ in 0..16 {
        spatial.tick(&mut universe);
    }
    let demander_segs = [SegmentId::new(1, 0), SegmentId::new(2, 0)];
    let (demander_seg, corr) = first_pending_correlation(&spatial, &demander_segs);
    let pending = spatial
        .segment_spatial(demander_seg)
        .expect("segment_spatial entry present")
        .lock()
        .expect("spatial lock poisoned")
        .pending_requests()
        .get(&corr)
        .copied()
        .expect("pending present at snapshot time");

    // Future-stamped (current + 1) qty-0 deposit, fresh non-colliding
    // correlation, ordered AFTER the drainer. (`CollidingDepositAddon`
    // doubles as a generic one-shot substrate producer here; the
    // correlation-collision aspect of its #121 home is irrelevant —
    // post-#121 the substrate seam is namespace-agnostic.)
    let mut producer = CollidingDepositAddon {
        target_port: CorePort {
            segment: demander_seg,
            port: PortId {
                station: pending.station_id,
                slot: pending.slot_id,
            },
        },
        target_tick: universe.current_tick() + 1,
        correlation: RequestId::new(0, 0, 4242),
        qty: 0,
        fired: false,
    };

    // Tick 1: spatial drains N, producer pushes at N+1. Tick 2: spatial
    // drains N+1 — removes the entry (no stale key remains) and applies
    // the qty-0 deposit against the live station. Tick 3: clean. No
    // panic in debug builds is the assertion.
    for _ in 0..3 {
        CompositionDriver::run(
            &mut universe,
            &mut [
                &mut spatial as &mut dyn Addon,
                &mut producer as &mut dyn Addon,
            ],
        );
    }
}

// =============================================================================
// GH #157 — same-tick producer-ordering dissolution + the multi-addon
// phase-visibility contract (codex round-1 MF1).
// =============================================================================

/// Reads `(station, slot)` item_count on the target segment.
fn slot_item_count(
    universe: &Universe,
    segment: SegmentId,
    station: StationId,
    slot: StationSlotId,
) -> u16 {
    universe
        .segment_arc(segment)
        .expect("segment exists")
        .lock()
        .expect("segment lock poisoned")
        .port_state()
        .station_arrays()
        .slot_state_item_count(station.idx(), slot.0 as usize)
        .unwrap_or(0)
}

/// GH #157 dissolution pin (application half): a same-tick qty>0
/// `PortDeposit` from an addon is APPLIED this tick in BOTH slice
/// orders relative to `SpatialSim` — core's wave-head drain runs after
/// every addon's `pre_core`, so slice order no longer decides whether
/// a same-tick effect lands. (Pre-#157, the producer-after-drainer
/// order silently leaked the entry and panicked the next tick.)
/// Asserted against a producer-free control universe over the same
/// tick to isolate the producer's +3 from any scenario-driven drone
/// delivery on the same station.
#[test]
fn same_tick_deposit_applies_in_both_slice_orders() {
    const WARMUP: u32 = 16;
    // Control: the identical deterministic scenario, no producer.
    let (mut u_control, mut s_control) = build_drone_universe();
    for _ in 0..WARMUP {
        s_control.tick(&mut u_control);
    }
    let demander_segs = [SegmentId::new(1, 0), SegmentId::new(2, 0)];
    let (target_seg, corr) = first_pending_correlation(&s_control, &demander_segs);
    let pending = s_control
        .segment_spatial(target_seg)
        .expect("segment_spatial entry present")
        .lock()
        .expect("spatial lock poisoned")
        .pending_requests()
        .get(&corr)
        .copied()
        .expect("pending present");
    s_control.tick(&mut u_control);
    let control_count =
        slot_item_count(&u_control, target_seg, pending.station_id, pending.slot_id);

    for producer_first in [true, false] {
        let (mut universe, mut spatial) = build_drone_universe();
        for _ in 0..WARMUP {
            spatial.tick(&mut universe);
        }
        // The producer pushes from its OWN pre_core hook, in the slice
        // position under test — the point of the pin is that even the
        // slice-LAST position (after SpatialSim's pre_core) lands
        // before the wave-head drain.
        let mut producer = CollidingDepositAddon {
            target_port: CorePort {
                segment: target_seg,
                port: PortId {
                    station: pending.station_id,
                    slot: pending.slot_id,
                },
            },
            target_tick: universe.current_tick(),
            correlation: RequestId::new(0, 0, 7777),
            qty: 3,
            fired: false,
        };
        if producer_first {
            CompositionDriver::run(
                &mut universe,
                &mut [
                    &mut producer as &mut dyn Addon,
                    &mut spatial as &mut dyn Addon,
                ],
            );
        } else {
            CompositionDriver::run(
                &mut universe,
                &mut [
                    &mut spatial as &mut dyn Addon,
                    &mut producer as &mut dyn Addon,
                ],
            );
        }
        let count = slot_item_count(&universe, target_seg, pending.station_id, pending.slot_id);
        assert_eq!(
            count,
            control_count + 3,
            "the same-tick deposit must be applied this tick \
             (producer_first={producer_first}) — slice order is irrelevant under the \
             GH #157 wave-head drain"
        );
        // No stale key leaked: the next tick's wave drain is clean.
        spatial.tick(&mut universe);
    }
}

/// Pure-observational addon recording a `(station, slot)` item_count
/// at both hooks.
struct SlotObservingAddon {
    segment: SegmentId,
    station: StationId,
    slot: StationSlotId,
    pre_core_seen: Vec<u16>,
    post_core_seen: Vec<u16>,
}

impl Addon for SlotObservingAddon {
    fn pre_core(&mut self, core: &Universe) {
        self.pre_core_seen
            .push(slot_item_count(core, self.segment, self.station, self.slot));
    }
    fn post_core(&mut self, core: &Universe) {
        self.post_core_seen
            .push(slot_item_count(core, self.segment, self.station, self.slot));
    }
}

/// GH #157 phase-visibility contract (codex round-1 MF1): **no**
/// addon's `pre_core` observes same-tick applied substrate effects —
/// they become visible from the wave onward, uniformly, regardless of
/// the observer's slice position relative to `SpatialSim`. Pre-#157 an
/// addon ordered AFTER `SpatialSim` saw the applied effects in its own
/// `pre_core` (the drone addon's pre_core drain had already run);
/// post-#157 both orders see {pre_core: stale, post_core: applied}.
#[test]
fn no_pre_core_observes_same_tick_substrate_effects() {
    for observer_first in [true, false] {
        // Quiet fixture: one demand station, a drone network with no
        // supplier anywhere — demand-gen runs but nothing ever matches,
        // so the only deposit is the staged one.
        let mut universe = Universe::new_sequential();
        let mut spatial = SpatialSim::new();
        let world = universe.add_world(WorldCoords::default());
        let _cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        spatial.add_drone_network();
        let segment_id = spatial
            .add_segment(&mut universe, world, SegmentBuilder::new().build())
            .expect("add segment");
        {
            let mut batch = SegmentMutationBatch::new();
            batch.add_station(StationSpec {
                config: StationConfig::new(
                    vec![StationSlotConfig::demand(ITEM, 100)],
                    SlotLimitConfigId(0),
                ),
                coordinates: GlobalPosition::at_origin(0, 0),
                network_id: DroneNetworkId(0),
                power_network_id: None,
                local_drones: DroneModeConfig::new(0),
                global_drones: DroneModeConfig::default(),
            });
            spatial
                .commit_segment_batch_paired(&mut universe, segment_id, batch)
                .unwrap()
                .unwrap();
        }
        let station = StationId::new(0);
        let slot = StationSlotId(0);

        // Stage a deposit due at the tick about to be processed.
        {
            let seg_arc = universe.segment_arc(segment_id).expect("segment exists");
            let mut seg = seg_arc.lock().expect("segment lock poisoned");
            let port = seg.port_state_mut();
            let station_generation = port
                .station_arrays()
                .generation(station.idx())
                .expect("station is live");
            port.enqueue_effect(
                universe.current_tick(),
                EnqueuedEffect {
                    correlation: RequestId::new(0, 0, 11),
                    effect: CoreEffect::PortDeposit {
                        port: CorePort {
                            segment: segment_id,
                            port: PortId { station, slot },
                        },
                        station_generation,
                        item: ITEM,
                        qty: 5,
                    },
                },
            );
        }

        let mut observer = SlotObservingAddon {
            segment: segment_id,
            station,
            slot,
            pre_core_seen: Vec::new(),
            post_core_seen: Vec::new(),
        };
        if observer_first {
            CompositionDriver::run(
                &mut universe,
                &mut [
                    &mut observer as &mut dyn Addon,
                    &mut spatial as &mut dyn Addon,
                ],
            );
        } else {
            CompositionDriver::run(
                &mut universe,
                &mut [
                    &mut spatial as &mut dyn Addon,
                    &mut observer as &mut dyn Addon,
                ],
            );
        }

        assert_eq!(
            observer.pre_core_seen,
            vec![0],
            "no addon pre_core observes the same-tick deposit \
             (observer_first={observer_first}) — it applies at the wave head, after \
             every pre_core"
        );
        assert_eq!(
            observer.post_core_seen,
            vec![5],
            "the wave-applied deposit is visible to every addon's post_core \
             (observer_first={observer_first})"
        );
    }
}

/// Direct stale-key trip on the addon-resident scheduler-event queue —
/// same standalone shape as `double_drain_scheduler_events_trips_assert`.
#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "stale scheduler_apply_queue entry before drain tick")]
fn stale_scheduler_event_below_drain_tick_trips_assert() {
    let mut spatial = SpatialSim::new();
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(WorldCoords::default());
    let seg_id = spatial
        .add_segment(&mut universe, world, SegmentBuilder::new().build())
        .expect("add segment");
    let state_mtx = spatial.segment_spatial(seg_id).expect("seeded");
    let mut state = state_mtx.lock().expect("spatial lock");
    state.enqueue_scheduler_event(
        0,
        SchedulerApplyEvent {
            correlation: RequestId::new(0, 0, 7),
            kind: SchedulerEventKind::DeliveryCleanup {
                demander: PortId {
                    station: StationId::NONE,
                    slot: StationSlotId(0),
                },
            },
        },
    );
    // Draining tick 1 with the tick-0 entry still queued models a
    // missed drain; the stale-key assert fires before the removal.
    let _ = state.drain_scheduler_events_at(1);
}
