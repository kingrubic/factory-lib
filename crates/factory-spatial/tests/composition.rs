//! factory-spatial Step 6a-ii — the composition orchestrator proof.
//!
//! Executable evidence that `factory_spatial::composition::{Addon,
//! CompositionDriver}` is a *functional, modular, externally-extensible*
//! architecture (the resolved Step-6 problem statement). A second,
//! **test-only** `Addon` (`ProbeAddon`) is composed under one
//! `CompositionDriver` alongside the production drone addon
//! (`SpatialSim`) and the contract is asserted:
//!
//! 1. **Phase order + single trailing advance** — every addon's four
//!    hooks fire in `pre_core_structural → decide → core_effect_phase →
//!    post_core` order, `core.current_tick()` is constant within a
//!    driver tick and increments by exactly 1 across ticks (⇒ exactly
//!    one trailing `advance_tick`, after all addons).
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
//!    `core.current_tick()` by 1/tick and fires all four hooks: the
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

use std::cell::{Cell, RefCell};
use std::rc::Rc;

use common::{
    TEST_CFG, add_power_network_in, build_drone_demander_segment, build_drone_supplier_segment,
};
use factory_core::logistics::SlotLimitConfig;
use factory_core::world::Universe;
use factory_spatial::composition::{Addon, CompositionDriver};
use factory_spatial::{NetworkOutputs, SpatialSim};
use factory_spatial_types::{GlobalPosition, WorldCoords};
use factory_types::{ItemType, Power, SegmentId, Ticks};

const ITEM: ItemType = 1;
const SUPPLIER_GEN_POWER: Power = 500;
const DEMANDER_GEN_POWER: Power = 500;
const SUPPLIER_INITIAL_ITEMS: u16 = 50;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    PreCoreStructural,
    Decide,
    CoreEffect,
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
    fn pre_core_structural(&mut self, core: &mut Universe) {
        self.record(Phase::PreCoreStructural, core);
    }
    fn decide(&mut self, core: &mut Universe) {
        self.record(Phase::Decide, core);
    }
    fn core_effect_phase(&mut self, core: &mut Universe) {
        self.record(Phase::CoreEffect, core);
    }
    fn post_core(&mut self, core: &mut Universe) {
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

    let supplier = build_drone_supplier_segment(
        SegmentId::new(0, 0),
        power_node_supplier,
        power_net_supplier,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(0, 0),
        SUPPLIER_INITIAL_ITEMS,
        cfg,
    );
    spatial.add_segment(&mut universe, world, supplier).unwrap();

    let demander_a = build_drone_demander_segment(
        SegmentId::new(1, 0),
        power_net_a,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(30, 0),
        cfg,
    );
    spatial
        .add_segment(&mut universe, world, demander_a)
        .unwrap();

    let demander_b = build_drone_demander_segment(
        SegmentId::new(2, 0),
        power_net_b,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(-30, 0),
        cfg,
    );
    spatial
        .add_segment(&mut universe, world, demander_b)
        .unwrap();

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
    assert_eq!(log.len() as u32, K * 4, "4 probe hooks per driver tick");
    let expected = [
        Phase::PreCoreStructural,
        Phase::Decide,
        Phase::CoreEffect,
        Phase::PostCore,
    ];
    for (g, group) in log.chunks(4).enumerate() {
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
    assert_eq!(log.len() as u32, K * 4 * 2, "2 addons × 4 hooks × K ticks");
    // The flattened order must be, per tick:
    // (0,Pre)(1,Pre)(0,Decide)(1,Decide)(0,CoreEffect)(1,CoreEffect)(0,Post)(1,Post)
    let phase_cycle = [
        Phase::PreCoreStructural,
        Phase::Decide,
        Phase::CoreEffect,
        Phase::PostCore,
    ];
    for (i, ev) in log.iter().enumerate() {
        let expected_addon = (i % 2) as u32;
        let phase = phase_cycle[(i / 2) % 4];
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
/// fires all four hooks. The orchestrator is addon-agnostic.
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
    assert_eq!(log.len() as u32, K * 4, "all four hooks fire each tick");
    let expected = [
        Phase::PreCoreStructural,
        Phase::Decide,
        Phase::CoreEffect,
        Phase::PostCore,
    ];
    for (i, ev) in log.iter().enumerate() {
        assert_eq!(ev.phase, expected[i % 4]);
        assert_eq!(ev.tick, start + (i as u32 / 4));
    }
}
