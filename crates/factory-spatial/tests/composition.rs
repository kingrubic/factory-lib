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
use factory_core::drone::{CoreEffect, CorePort, EffectKind, EnqueuedEffect};
use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::TombstonedArrays;
use factory_core::utils::builders::SegmentBuilder;
use factory_core::world::Universe;
use factory_spatial::composition::{Addon, CompositionDriver};
use factory_spatial::segment_spatial_state::{SchedulerApplyEvent, SchedulerEventKind};
use factory_spatial::{NetworkOutputs, SpatialSim};
use factory_spatial_types::{GlobalPosition, WorldCoords};
use factory_types::{
    ItemType, PortId, Power, RequestId, SegmentId, StationId, StationSlotId, Ticks,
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

/// Stable structural fingerprint of a `NetworkOutputs` (it derives
/// neither `PartialEq` nor `Debug`; the per-field lengths are a
/// deterministic projection sufficient to prove `take_outputs()`
/// returns the same outputs as the drone-only `tick`).
fn outputs_fingerprint(o: &NetworkOutputs) -> (usize, usize, usize, usize, usize) {
    (
        o.pending_capacity.len(),
        o.pending_demand_requests.len(),
        o.pending_dispatch_failures.len(),
        o.demand_expirations.len(),
        o.flights.len(),
    )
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
    let mut fp_a = Vec::with_capacity(K as usize);
    for _ in 0..K {
        let out = s_a.tick(&mut u_a);
        fp_a.push(outputs_fingerprint(&out));
        hash_a.push(s_a.state_hash(&u_a));
    }

    // Composed path: SpatialSim + a pure-observational probe, outputs
    // recovered via take_outputs().
    let (mut u_b, mut s_b) = build_drone_universe();
    let log = Rc::new(RefCell::new(Vec::new()));
    let seq = Rc::new(Cell::new(0u64));
    let mut probe = ProbeAddon::new(0, &log, &seq);
    let mut hash_b = Vec::with_capacity(K as usize);
    let mut fp_b = Vec::with_capacity(K as usize);
    for _ in 0..K {
        CompositionDriver::run(
            &mut u_b,
            &mut [&mut s_b as &mut dyn Addon, &mut probe as &mut dyn Addon],
        );
        fp_b.push(outputs_fingerprint(&s_b.take_outputs()));
        hash_b.push(s_b.state_hash(&u_b));
    }

    assert_eq!(
        hash_a, hash_b,
        "composition must not perturb the drone addon (state_hash trajectory byte-identical)",
    );
    assert_eq!(
        fp_a, fp_b,
        "take_outputs() recovers the same per-tick NetworkOutputs as the drone-only tick()",
    );
    // Teeth: the scenario actually exercised flights, so the equality
    // above is non-vacuous.
    assert!(
        fp_a.iter().any(|f| f.4 > 0),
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
        let _ = spatial.take_outputs();
        let h1 = spatial.state_hash(&universe);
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
                kind: EffectKind::Deposit,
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
// Same shape as the D3 tests above, but for the three per-segment
// drain channels:
//   * `SegmentPortState::drain_effects_at`
//   * `Segment::take_port_observables`
//   * `SegmentSpatialState::drain_scheduler_events_at`
//
// Pre-fix all three were doc-only "exactly one consuming addon per
// orchestrator tick" contracts; a second tick-time drain silently
// returned an empty `Vec`. Post-fix they `debug_assert!` (debug-only,
// release builds compile to no-ops). Reset per tick by
// `Universe::reset_per_tick_segment_drain_counters` +
// `SpatialSim::reset_segment_spatial_drain_counters` (driven from
// `CompositionDriver::run` + `SpatialSim::pre_core` respectively).

/// Test-only addon that drains `port.drain_effects_at(current_tick)`
/// on every segment from its `pre_core` hook. Composed with
/// another instance of itself, the second drain trips the per-segment
/// debug-assert.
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

#[test]
fn solitary_per_segment_drains_reset_between_ticks() {
    // Both single-drainer addons run two ticks in a row; the per-tick
    // reset (driven from `CompositionDriver::run` /
    // `SpatialSim::pre_core`) must clear the per-segment counters so
    // the second tick's drain stays under the contract.
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(WorldCoords::default());
    let _ = universe
        .add_segment(world, SegmentBuilder::new().build())
        .expect("add segment");
    let mut effects = EffectsDrainingAddon;
    let mut observables = PortObservablesDrainingAddon;
    CompositionDriver::run(
        &mut universe,
        &mut [
            &mut effects as &mut dyn Addon,
            &mut observables as &mut dyn Addon,
        ],
    );
    CompositionDriver::run(
        &mut universe,
        &mut [
            &mut effects as &mut dyn Addon,
            &mut observables as &mut dyn Addon,
        ],
    );
}

#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "channel-ownership contract violated")]
fn two_addons_both_draining_effects_trips_assert() {
    // Two tick-time draining addons on the same channel: the second
    // drain in the same orchestrator tick MUST trip the per-segment
    // channel-ownership debug-assert (post-#118 review #121
    // footgun-2).
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(WorldCoords::default());
    let _ = universe
        .add_segment(world, SegmentBuilder::new().build())
        .expect("add segment");
    let mut a = EffectsDrainingAddon;
    let mut b = EffectsDrainingAddon;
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
/// `target_port` at `target_tick`, with the supplied `correlation`.
/// `target_port` is set to the demander's real `(station, slot)`
/// captured from the live `pending_requests` entry; deposit `item` /
/// `qty` are 0 so `add_items` is a no-op (we only care about the
/// `pending_requests` side effect, not the substrate items).
struct CollidingDepositAddon {
    target_port: CorePort,
    target_tick: Ticks,
    correlation: RequestId,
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
                kind: EffectKind::Deposit,
                effect: CoreEffect::PortDeposit {
                    port: self.target_port,
                    station_generation,
                    item: 0,
                    qty: 0,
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
    // and the demander's `pending_requests` is non-empty. The baseline
    // 1s2d sequence first inserts a pending around tick ~5-10 (demand
    // gen → network match → flight emission); 16 ticks is well past
    // that threshold and well before the first delivery (~tick 12+).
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
    // **#128 ordering:** the collider must precede `SpatialSim` in the
    // slice. Post-collapse `SpatialSim` drains the per-segment effect
    // queue inside its own `pre_core` (the folded ex-`apply_due_effects`
    // drain); a same-tick enqueue from a *later*-slice addon would land
    // after that drain and never be applied this tick (a vacuous test).
    // Running the collider first makes its `dispatch_tick ==
    // current_tick` deposit visible to `SpatialSim`'s `pre_core` drain,
    // so the deposit IS applied via `apply_core_effect` — the exact path
    // whose pre-#121 inline `pending_requests.remove` this test guards.
    // Slice order does not affect the namespace-isolation property under
    // test.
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
// panic on the next drain. The canonical producer is a same-tick-
// enqueueing addon ordered AFTER the draining addon (the composition
// module doc's "Same-tick producer ordering" hazard); future-stamped
// producers are order-independent (negative control below).

/// A same-tick producer ordered AFTER the drainer leaks a never-applied
/// entry; the next tick's drain trips the stale-key assert.
#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "stale effect_apply_queue entry below drain tick")]
fn same_tick_enqueue_after_drainer_trips_stale_key_assert() {
    let mut spatial = SpatialSim::new();
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(WorldCoords::default());
    let segment_id = spatial
        .add_segment(&mut universe, world, SegmentBuilder::new().build())
        .expect("add segment");

    // Push at the tick about to be processed — ordered AFTER the
    // draining addon, so the push lands after `SpatialSim::pre_core`'s
    // drain for that tick already ran. (The mirror of the #121 test's
    // `[collider, SpatialSim]` ordering note.)
    let mut late = EnqueuingAddon {
        segment: segment_id,
        marker: 1,
        push_at_tick: universe.current_tick(),
    };

    // Tick 1: spatial drains tick N (clean), then `late` pushes at N —
    // a key whose drain has passed. Tick 2: spatial's drain at N+1
    // sees the stale key N and panics (debug builds). The panic fires
    // at drain time, before any apply, so the marker effect's
    // `StationId::NONE` target is never dereferenced.
    for _ in 0..2 {
        CompositionDriver::run(
            &mut universe,
            &mut [&mut spatial as &mut dyn Addon, &mut late as &mut dyn Addon],
        );
    }
}

/// Negative control — a FUTURE-stamped producer ordered after the
/// drainer is order-independent (the documented safe case): its entry
/// drains and applies on its own tick, and no stale-key assert fires.
#[test]
fn future_stamped_enqueue_after_drainer_is_order_independent() {
    let (mut universe, mut spatial) = build_drone_universe();

    // Warm up until a pending request is live so a REAL (station, slot)
    // can be targeted: the production drain's cache-tracking collection
    // marks the deposit's station dirty unconditionally, and a sentinel
    // station would trip `set_with_grow`'s bounds debug-assert instead
    // of exercising the queue path under test.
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

/// Direct stale-key trip on the addon-resident scheduler-event queue —
/// same standalone shape as `double_drain_scheduler_events_trips_assert`.
#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "stale scheduler_apply_queue entry below drain tick")]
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
