//! Empirical characterization of priority-port router steady-state behavior.
//!
//! Interpreted-only fixtures (no `compile()`) that drive `Segment::run`
//! directly, like `router_topologies.rs`, pinning what a priority-bearing
//! router *actually* does in steady state. This is the ground-truth measurement
//! the compiled-mode priority-router eligibility rules are calibrated against —
//! not the router module-doc's idealized 3-phase description.
//!
//! # Two things dominate every result
//!
//! ## 1. The buffer model
//! A router's own input/output connection buffers are single-stack; items pile
//! up (or back-pressure) at the downstream **factory input buffers**
//! (`InputItem`), whose depth is the per-connection slot limit resolved at run
//! time from the `SlotLimitConfigRegistry` passed to `Segment::run`.
//!
//! * **Unlimited buffers** — `SlotLimitConfigRegistry::with_unlimited()`, which
//!   the compiled-mode `can_compile`/parity tests run with: a priority-out
//!   target's input buffer never fills, so the router never spills to its
//!   round-robin outputs. Priority-out then *structurally starves* its sibling
//!   branches — even at exact demand — and round-robin splits blindly (no
//!   self-heal).
//! * **Finite buffers** (slot limit 10/64 — realistic gameplay configs): the
//!   priority target's input buffer saturates and back-pressures, so the router
//!   spills off the full branch. Both priority and round-robin then self-heal
//!   *unless the priority target is a non-back-pressuring sink* (a large
//!   storage — fixture 6).
//!
//! So "finite back-pressure makes RR self-heal" is not a universal premise: it
//! is false under the unlimited model the compiled-mode suite runs with. Both
//! regimes are pinned below; the eligibility rules admit only the shapes that
//! measure equivalent across both.
//!
//! ## 2. The wake handshake (throughput)
//! After routing, a router wakes its upstream/downstream belts *and re-arms
//! itself* at `current_tick + 1` (`scalar_exec.rs::run_router_buffer_scalar`).
//! That self-wake keeps a router at **full duty**: a single output branch now
//! sustains ~1/t everywhere (see `router_branch_throughput_full_duty`). The old
//! 0.5/t reading was a parity phase-lock specific to a one-item feed belt — its
//! only wake source was the feed belt's push, so the router landed on a still-full
//! output every other tick and burned the woken tick. The self-wake breaks that
//! lock, so it is gone; there is no longer a single-branch throughput cap (the
//! compiled-mode R4/R5 wake-cap rules were retired accordingly). The decisive
//! convergence measurement (fixture 3) still taps the router split into a
//! non-back-pressuring storage, which reads the router's routing rate directly
//! without a downstream consumer's cycle in the way.

use super::super::common::count_items;
use factory_core::logistics::{SlotLimitConfig, SlotLimitConfigRegistry, StackSizeConfig};
use factory_core::utils::builders::{
    EdgeSpec, Endpoint, FactoryBuilder, RouterPortKind, SegmentBuilder,
};
use factory_core::world::Segment;
use factory_types::{ItemType, SlotLimitConfigId};

const X: ItemType = 1; // routed item
const Y: ItemType = 2; // C1 output
const Z: ItemType = 3; // C2 output
const A: ItemType = 4; // P_a distinct (merger diagnostic)
const B: ItemType = 5; // P_b distinct (merger diagnostic)
const F1: ItemType = 10; // P1 fuel
const F2: ItemType = 11; // P2 fuel

const UNLIMITED: u16 = u16::MAX;
const FINITE: u16 = 64; // representative realistic slot limit (codebase uses 10..=100)

const WARMUP: u32 = 500;
const WINDOW: u32 = 500;

/// Registry with two configs: index 0 = connection-buffer slot limit under test
/// (governs back-pressure); index 1 = unlimited (storages + fuel — never the
/// bottleneck, and legal to prefill).
fn registry(
    buf_limit: u16,
) -> (
    SlotLimitConfigRegistry,
    SlotLimitConfigId,
    SlotLimitConfigId,
) {
    let mut r = SlotLimitConfigRegistry::new();
    let buf = r.add(SlotLimitConfig::new(buf_limit));
    let store = r.add(SlotLimitConfig::new(UNLIMITED));
    (r, buf, store)
}

fn run(seg: &mut Segment, ticks: u32, reg: &SlotLimitConfigRegistry) {
    let cfg = StackSizeConfig::default();
    for _ in 0..ticks {
        seg.prepare_sync_bitmaps();
        seg.run(&[], &cfg, reg);
    }
}

fn count(seg: &Segment, storage_idx: usize, item: ItemType) -> i64 {
    count_items(&seg.storages()[storage_idx], item) as i64
}

/// Assert two consecutive equal-length windows agree (steady state). Near-zero
/// rates get a small absolute slack; otherwise within ~2%.
fn assert_steady(label: &str, win_a: i64, win_b: i64) {
    let tol = (win_a.max(win_b) / 25).max(4);
    assert!(
        (win_a - win_b).abs() <= tol,
        "{label}: windows not steady: {win_a} vs {win_b} (tol {tol})"
    );
}

/// Fuel-fed producer: 1 fuel -> 1 X, 1-tick cycle => <=1/t, metered by fuel
/// drawdown (a public storage read; connection-buffer reads are pub(crate)).
fn producer(fuel: ItemType) -> FactoryBuilder {
    FactoryBuilder::processor(vec![(fuel, 1)], vec![(X, 1)], 1)
}
fn consumer(out: ItemType, cycle: u16) -> FactoryBuilder {
    FactoryBuilder::processor(vec![(X, 1)], vec![(out, 1)], cycle)
}

const FULL: i64 = WINDOW as i64; // items for a sustained 1/t over one window
const HALF: i64 = FULL / 2; //     items for a sustained 0.5/t

// =============================================================================
// Characterization — a single router output branch sustains full duty (~1/t).
//
// producer 1/t -> R(1 input / 1 output) -> C(1/t) -> storage sustains ~1/t for
// EVERY in/out port-kind and BOTH buffer models. The feed belt holds one item
// at a time, so it only re-pushes into the router input on alternate ticks. The
// router breaks that parity phase-lock by re-arming itself (a self-wake) on
// every routed tick: it stays due when the freed input is re-pushed and runs at
// full duty rather than the half-duty a push-only wake source would impose.
// =============================================================================

#[test]
fn router_branch_throughput_full_duty() {
    for buf_limit in [UNLIMITED, FINITE] {
        for (in_k, on) in [
            (RouterPortKind::Priority, "pri"),
            (RouterPortKind::RoundRobin, "rr"),
        ] {
            for (out_k, ol) in [
                (RouterPortKind::Priority, "pri"),
                (RouterPortKind::RoundRobin, "rr"),
            ] {
                let (reg, _buf, store) = registry(buf_limit);
                let mut seg = SegmentBuilder::new()
                    .factory(producer(F1))
                    .factory(consumer(Y, 1))
                    .storage_with_items(store, F1, 60000)
                    .storage(600, store)
                    .edge(EdgeSpec::storage_to_factory(0, 0, 0))
                    .edge(EdgeSpec::to_router(Endpoint::factory(0), 0, in_k))
                    .edge(EdgeSpec::from_router(
                        0,
                        out_k,
                        Endpoint::factory_port(1, 0),
                    ))
                    .connect_factory_to_storage(1, 1)
                    .build_with_registry(&reg);
                run(&mut seg, WARMUP, &reg);
                let c0 = count(&seg, 1, Y);
                run(&mut seg, WINDOW, &reg);
                let rate = count(&seg, 1, Y) - c0;
                eprintln!("THROUGHPUT buf={buf_limit} in={on} out={ol}: {rate}/{WINDOW}t");
                assert!(
                    (rate - FULL).abs() <= FULL / 8,
                    "single-branch router sustains full duty ~1/t \
                     (self-wake breaks the parity phase-lock): got {rate}"
                );
            }
        }
    }
}

// =============================================================================
// Fixture 1 — priority splitter, exact (fractional) demands, no convergence.
//
// producer 1/t -> R{ priority-out -> C1 (0.5/t), round-robin-out -> C2 (0.5/t) }
//
// Q: does priority-out starve round-robin-out at exact combined demand?
//   * Unlimited: YES — priority-out's infinite target sinks everything; C2 = 0.
//   * Finite:    NO  — priority-out back-pressures and spills; both get 0.5/t.
// =============================================================================

fn build_splitter(store: SlotLimitConfigId) -> SegmentBuilder {
    SegmentBuilder::new()
        .factory(producer(F1)) // f0 P
        .factory(consumer(Y, 2)) // f1 C1 (pri-out) 0.5/t
        .factory(consumer(Z, 2)) // f2 C2 (rr-out) 0.5/t
        .storage_with_items(store, F1, 60000) // s0 fuel
        .storage(600, store) // s1 C1 out
        .storage(600, store) // s2 C2 out
        .edge(EdgeSpec::storage_to_factory(0, 0, 0))
        .edge(EdgeSpec::to_router(
            Endpoint::factory(0),
            0,
            RouterPortKind::Priority,
        ))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::Priority,
            Endpoint::factory_port(1, 0),
        ))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::RoundRobin,
            Endpoint::factory_port(2, 0),
        ))
        .connect_factory_to_storage(1, 1)
        .connect_factory_to_storage(2, 2)
}

#[test]
fn fixture1_priority_splitter() {
    // Unlimited: priority-out starves round-robin-out.
    {
        let (reg, _buf, store) = registry(UNLIMITED);
        let mut seg = build_splitter(store).build_with_registry(&reg);
        run(&mut seg, WARMUP, &reg);
        let (y0, z0) = (count(&seg, 1, Y), count(&seg, 2, Z));
        run(&mut seg, WINDOW, &reg);
        let (y1, z1) = (count(&seg, 1, Y), count(&seg, 2, Z));
        run(&mut seg, WINDOW, &reg);
        let (y2, _z2) = (count(&seg, 1, Y), count(&seg, 2, Z));
        assert_steady("fx1 unlim C1", y1 - y0, y2 - y1);
        eprintln!("FX1 unlimited: C1(pri)={} C2(rr)={}", y1 - y0, z1 - z0);
        assert!((y1 - y0 - HALF).abs() <= HALF / 6, "C1(pri) ~0.5/t");
        assert!(
            z1 - z0 <= 4,
            "C2(rr) STARVED to ~0 under unlimited: {}",
            z1 - z0
        );
    }
    // Finite: both branches satisfied at 0.5/t.
    {
        let (reg, _buf, store) = registry(FINITE);
        let mut seg = build_splitter(store).build_with_registry(&reg);
        run(&mut seg, WARMUP, &reg);
        let (y0, z0) = (count(&seg, 1, Y), count(&seg, 2, Z));
        run(&mut seg, WINDOW, &reg);
        let (y1, z1) = (count(&seg, 1, Y), count(&seg, 2, Z));
        run(&mut seg, WINDOW, &reg);
        let (y2, z2) = (count(&seg, 1, Y), count(&seg, 2, Z));
        assert_steady("fx1 finite C1", y1 - y0, y2 - y1);
        assert_steady("fx1 finite C2", z1 - z0, z2 - z1);
        eprintln!("FX1 finite: C1(pri)={} C2(rr)={}", y1 - y0, z1 - z0);
        assert!((y1 - y0 - HALF).abs() <= HALF / 6, "C1(pri) ~0.5/t");
        assert!((z1 - z0 - HALF).abs() <= HALF / 6, "C2(rr) ~0.5/t (shared)");
    }
}

// =============================================================================
// Fixture 2 — priority merger (priority-in + round-robin-in -> one output).
//
// Over-supplied: P_a (priority-in) + P_b (round-robin-in) -> R -> sink.
// Distinct items reveal which input reaches the sink.
// Answer (BOTH models): the priority input wins; the round-robin input starves.
// =============================================================================

#[test]
fn fixture2_priority_merger() {
    for buf_limit in [UNLIMITED, FINITE] {
        let (reg, _buf, store) = registry(buf_limit);
        let mut seg = SegmentBuilder::new()
            .factory(FactoryBuilder::source(A, 1, 1)) // f0 P_a (priority-in)
            .factory(FactoryBuilder::source(B, 1, 1)) // f1 P_b (round-robin-in)
            .storage(2000, store) // s0 merged sink
            .edge(EdgeSpec::to_router(
                Endpoint::factory(0),
                0,
                RouterPortKind::Priority,
            ))
            .edge(EdgeSpec::to_router(
                Endpoint::factory(1),
                0,
                RouterPortKind::RoundRobin,
            ))
            .edge(EdgeSpec::from_router(
                0,
                RouterPortKind::Priority,
                Endpoint::storage(0),
            ))
            .build_with_registry(&reg);
        run(&mut seg, WARMUP + WINDOW, &reg);
        let a = count(&seg, 0, A);
        let b = count(&seg, 0, B);
        eprintln!("FX2 buf={buf_limit}: pri-in item A={a} rr-in item B={b}");
        assert!(a > 100, "priority-in supplies the merge output: {a}");
        assert!(
            b <= 4,
            "round-robin-in fully starved under over-supply: {b}"
        );
    }
}

// =============================================================================
// Fixture 3 — THE KEY ONE: convergence contention.
//
// P1 1/t -> R{ priority-out -> C2, round-robin-out(sibling) }
// P2 1/t -> C2 directly (belt, no router)        [component balance 2/t == 2/t]
//
// The decisive question is whether R's priority-out WINS a share of C2's intake
// (routing supply into C2 and starving the sibling) or LOSES to P2's
// back-pressure (routing everything to the sibling — self-heal). We tap R's
// sibling (round-robin) output into a non-back-pressuring storage so the
// measurement is free of the single-branch throughput confounder.
//
// R -> sibling (i.e. supply routed AWAY from C2), per window:
//   * Unlimited priority : 0      -> priority-out WINS C2 entirely; sibling STARVED.
//   * Unlimited roundrobin: 0.5/t -> R splits blindly (no self-heal).
//   * Finite  priority   : 1/t    -> priority-out LOSES C2 to P2; SELF-HEAL.
//   * Finite  roundrobin : 1/t    -> self-heal.
// So priority's structural starvation is an UNLIMITED-buffer phenomenon.
// =============================================================================

/// Returns (P1_achieved, R_routed_to_sibling, C2_rate) over a steady window.
fn measure_convergence_split(all_rr: bool, buf_limit: u16) -> (i64, i64, i64) {
    let out_kind = if all_rr {
        RouterPortKind::RoundRobin
    } else {
        RouterPortKind::Priority
    };
    let (reg, _buf, store) = registry(buf_limit);
    // f0=P1, f1=P2, f2=C2 (priority-out target + P2 direct)
    // s0=F1 fuel, s1=F2 fuel, s2=sibling storage (measures supply routed off C2), s3=C2 out
    let mut seg = SegmentBuilder::new()
        .factory(producer(F1)) // P1
        .factory(producer(F2)) // P2
        .factory(consumer(Z, 1)) // C2 (demand 1/t)
        .storage_with_items(store, F1, 60000)
        .storage_with_items(store, F2, 60000)
        .storage(1600, store) // s2 sibling (R round-robin-out)
        .storage(1600, store) // s3 C2 out
        .edge(EdgeSpec::storage_to_factory(0, 0, 0))
        .edge(EdgeSpec::storage_to_factory(1, 1, 0))
        .edge(EdgeSpec::to_router(
            Endpoint::factory(0),
            0,
            RouterPortKind::Priority,
        )) // P1 -> R
        .edge(EdgeSpec::from_router(
            0,
            out_kind,
            Endpoint::factory_port(2, 0),
        )) // R -> C2
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::RoundRobin,
            Endpoint::storage(2),
        )) // R sibling -> storage
        .edge(EdgeSpec::new(
            Endpoint::factory(1),
            Endpoint::factory_port(2, 0),
        )) // P2 -> C2
        .connect_factory_to_storage(2, 3)
        .build_with_registry(&reg);
    run(&mut seg, WARMUP, &reg);
    let (f1a, sa, za) = (count(&seg, 0, F1), count(&seg, 2, X), count(&seg, 3, Z));
    run(&mut seg, WINDOW, &reg);
    let (f1b, sb, zb) = (count(&seg, 0, F1), count(&seg, 2, X), count(&seg, 3, Z));
    run(&mut seg, WINDOW, &reg);
    let (sc, zc) = (count(&seg, 2, X), count(&seg, 3, Z));
    assert_steady("fx3 sibling", sb - sa, sc - sb);
    assert_steady("fx3 C2", zb - za, zc - zb);
    (f1a - f1b, sb - sa, zb - za)
}

#[test]
fn fixture3_convergence_priority_vs_rr() {
    // ---- Unlimited buffers (compiled-mode's model) ----
    let (_p1, sib_pri, c2_pri) = measure_convergence_split(false, UNLIMITED);
    let (_p1, sib_rr, c2_rr) = measure_convergence_split(true, UNLIMITED);
    eprintln!("FX3 UNLIMITED: sibling pri={sib_pri} rr={sib_rr} | C2 pri={c2_pri} rr={c2_rr}");
    assert!(
        sib_pri <= 4,
        "unlimited priority: R routes ~0 off C2 -> sibling STARVED: {sib_pri}"
    );
    assert!(
        (sib_rr - HALF).abs() <= HALF / 4,
        "unlimited rr: R splits ~0.5/t off C2: {sib_rr}"
    );
    assert!(
        sib_pri < sib_rr,
        "unlimited: priority under-feeds the sibling vs rr"
    );

    // ---- Finite buffers (realistic back-pressure) ----
    let (_p1, sib_pri, c2_pri) = measure_convergence_split(false, FINITE);
    let (_p1, sib_rr, c2_rr) = measure_convergence_split(true, FINITE);
    eprintln!(
        "FX3 FINITE({FINITE}): sibling pri={sib_pri} rr={sib_rr} | C2 pri={c2_pri} rr={c2_rr}"
    );
    // Both self-heal: P2's back-pressure pushes R off C2, so R routes ~1/t to the sibling.
    assert!(
        (sib_pri - FULL).abs() <= FULL / 8,
        "finite priority: R SELF-HEALS off C2 (~1/t to sibling): {sib_pri}"
    );
    assert!(
        (sib_rr - FULL).abs() <= FULL / 8,
        "finite rr: self-heal (~1/t to sibling): {sib_rr}"
    );
    // C2 stays satisfied at ~1/t in every case (P2 alone can feed it).
    for c2 in [c2_pri, c2_rr] {
        assert!((c2 - FULL).abs() <= FULL / 8, "C2 fed ~1/t: {c2}");
    }
}

// The plan's literal form of fixture 3 has C1 as a *consumer* ("demands 1/t").
// Observed C1 (consumer, /window): unlimited pri = 0, unlimited rr = 0.5/t,
// finite pri = 1/t, finite rr = 1/t. The priority twin under-feeds C1 below the
// round-robin twin only under UNLIMITED buffers (structural starvation); under
// finite back-pressure both self-heal to full duty (the single-branch wake cap
// that formerly held finite-priority at 0.5/t is gone now that the router
// re-arms itself each routed tick).
fn measure_convergence_consumer(all_rr: bool, buf_limit: u16) -> (i64, i64) {
    let out_kind = if all_rr {
        RouterPortKind::RoundRobin
    } else {
        RouterPortKind::Priority
    };
    let (reg, _buf, store) = registry(buf_limit);
    let mut seg = SegmentBuilder::new()
        .factory(producer(F1)) // P1
        .factory(producer(F2)) // P2
        .factory(consumer(Y, 1)) // f2 C1 (sibling consumer)
        .factory(consumer(Z, 1)) // f3 C2
        .storage_with_items(store, F1, 60000)
        .storage_with_items(store, F2, 60000)
        .storage(1600, store) // s2 C1 out
        .storage(1600, store) // s3 C2 out
        .edge(EdgeSpec::storage_to_factory(0, 0, 0))
        .edge(EdgeSpec::storage_to_factory(1, 1, 0))
        .edge(EdgeSpec::to_router(
            Endpoint::factory(0),
            0,
            RouterPortKind::Priority,
        ))
        .edge(EdgeSpec::from_router(
            0,
            out_kind,
            Endpoint::factory_port(3, 0),
        )) // R -> C2
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::RoundRobin,
            Endpoint::factory_port(2, 0),
        )) // R -> C1
        .edge(EdgeSpec::new(
            Endpoint::factory(1),
            Endpoint::factory_port(3, 0),
        )) // P2 -> C2
        .connect_factory_to_storage(2, 2)
        .connect_factory_to_storage(3, 3)
        .build_with_registry(&reg);
    run(&mut seg, WARMUP, &reg);
    let (ya, za) = (count(&seg, 2, Y), count(&seg, 3, Z));
    run(&mut seg, WINDOW, &reg);
    let (yb, zb) = (count(&seg, 2, Y), count(&seg, 3, Z));
    run(&mut seg, WINDOW, &reg);
    let (yc, zc) = (count(&seg, 2, Y), count(&seg, 3, Z));
    assert_steady("fx3c C1", yb - ya, yc - yb);
    assert_steady("fx3c C2", zb - za, zc - zb);
    (yb - ya, zb - za)
}

#[test]
fn fixture3_convergence_consumer_rates() {
    let (c1_pri_u, _) = measure_convergence_consumer(false, UNLIMITED);
    let (c1_rr_u, _) = measure_convergence_consumer(true, UNLIMITED);
    let (c1_pri_f, _) = measure_convergence_consumer(false, FINITE);
    let (c1_rr_f, _) = measure_convergence_consumer(true, FINITE);
    eprintln!(
        "FX3-consumer C1: unlim pri={c1_pri_u} rr={c1_rr_u} | finite pri={c1_pri_f} rr={c1_rr_f}"
    );
    assert!(
        c1_pri_u <= 4,
        "unlimited priority twin STARVES C1 consumer to ~0: {c1_pri_u}"
    );
    assert!(
        (c1_rr_u - HALF).abs() <= HALF / 4,
        "unlimited rr C1 ~0.5/t: {c1_rr_u}"
    );
    assert!(
        (c1_pri_f - FULL).abs() <= FULL / 8,
        "finite priority C1 ~1/t (self-heals; single-branch wake cap lifted): {c1_pri_f}"
    );
    assert!(
        (c1_rr_f - FULL).abs() <= FULL / 8,
        "finite rr C1 ~1/t: {c1_rr_f}"
    );
    // The load-bearing comparison: priority under-feeds C1 vs rr only under
    // UNLIMITED buffers (structural starvation). Under finite back-pressure both
    // self-heal to full duty — the single-branch wake cap that formerly split
    // them is gone, so they measure equal.
    assert!(c1_pri_u < c1_rr_u, "unlimited: priority < rr");
    assert!(
        (c1_pri_f - c1_rr_f).abs() <= FULL / 8,
        "finite: priority and rr both self-heal to ~1/t: {c1_pri_f} vs {c1_rr_f}"
    );
}

// =============================================================================
// Fixture 4 — all-round-robin twin of fixture 3 (baseline). Under finite
// back-pressure it is the balanced, self-healing baseline (C1 = C2 = 1/t) that
// the priority twin now matches (fixture 3's finite arm asserts the parity);
// only the UNLIMITED regime still separates the twins (structural starvation).
// =============================================================================

#[test]
fn fixture4_all_rr_baseline_self_heals() {
    let (c1, c2) = measure_convergence_consumer(true, FINITE);
    eprintln!("FX4 finite all-rr baseline: C1={c1} C2={c2}");
    assert!(
        (c1 - FULL).abs() <= FULL / 8,
        "RR baseline feeds C1 fully (1/t): {c1}"
    );
    assert!(
        (c2 - FULL).abs() <= FULL / 8,
        "RR baseline feeds C2 fully (1/t): {c2}"
    );
}

// =============================================================================
// Fixture 5 — priority spill timing: within-tick, not deferred.
//
// R{ priority-out -> C_slow (never consumes in-window), round-robin-out -> C_open }.
// `route_buffers` Phase 1 tries priority outputs THEN round-robin outputs in one
// call (router.rs `try_assign_buffer_to_outputs`), so an item whose priority
// target is full spills to round-robin the SAME router tick. Empirically: while
// the priority target is stuck, the round-robin output receives ~1 item/tick —
// no per-item stall, i.e. the spill is not deferred a tick.
// =============================================================================

#[test]
fn fixture5_priority_spill_is_within_tick() {
    let (reg, _buf, store) = registry(1); // tight buffers so the priority target backs up fast
    let mut seg = SegmentBuilder::new()
        .factory(FactoryBuilder::source(X, 1, 1)) // f0 producer
        .factory(consumer(Y, 60000)) // f1 priority target: effectively never consumes
        .factory(consumer(Z, 1)) // f2 round-robin target: open
        .storage(600, store)
        .storage(600, store)
        .edge(EdgeSpec::to_router(
            Endpoint::factory(0),
            0,
            RouterPortKind::Priority,
        ))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::Priority,
            Endpoint::factory_port(1, 0),
        ))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::RoundRobin,
            Endpoint::factory_port(2, 0),
        ))
        .connect_factory_to_storage(1, 0)
        .connect_factory_to_storage(2, 1)
        .build_with_registry(&reg);

    run(&mut seg, 30, &reg); // let the priority branch saturate
    let (y0, z0) = (count(&seg, 0, Y), count(&seg, 1, Z));
    run(&mut seg, 200, &reg);
    let (y1, z1) = (count(&seg, 0, Y), count(&seg, 1, Z));
    eprintln!(
        "FX5 spill: priority-target consumed {} (stuck), rr-target received {} /200t",
        y1 - y0,
        z1 - z0
    );
    assert_eq!(y1 - y0, 0, "priority target does not consume (backed up)");
    assert!(
        z1 - z0 >= 180,
        "rr output receives ~1/t while priority target is full (within-tick spill): {}",
        z1 - z0
    );
}

// =============================================================================
// Fixture 6 — router -> storage branch.
//
// producer 1/t -> R{ priority-out -> S (large storage), round-robin-out -> C (1/t) }
// A large storage never back-pressures, so a priority-out into it is a permanent
// infinite sink — model-INDEPENDENT starvation.
//
// Answer (BOTH buffer models):
//   * priority twin:  S takes ~1/t, C is fully starved (=0).
//   * round-robin twin: R alternates, S and C each get ~0.5/t.
// =============================================================================

fn build_router_storage(all_rr: bool, store: SlotLimitConfigId) -> SegmentBuilder {
    let out_kind = if all_rr {
        RouterPortKind::RoundRobin
    } else {
        RouterPortKind::Priority
    };
    // f0=P, f1=C ; s0=fuel, s1=router storage branch, s2=C out
    SegmentBuilder::new()
        .factory(producer(F1)) // f0 P
        .factory(consumer(Y, 1)) // f1 C
        .storage_with_items(store, F1, 60000) // s0 fuel
        .storage(1600, store) // s1 router storage branch
        .storage(1600, store) // s2 C out
        .edge(EdgeSpec::storage_to_factory(0, 0, 0))
        .edge(EdgeSpec::to_router(
            Endpoint::factory(0),
            0,
            RouterPortKind::Priority,
        ))
        .edge(EdgeSpec::from_router(0, out_kind, Endpoint::storage(1)))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::RoundRobin,
            Endpoint::factory_port(1, 0),
        ))
        .connect_factory_to_storage(1, 2)
}

#[test]
fn fixture6_router_to_storage_branch() {
    for buf_limit in [UNLIMITED, FINITE] {
        // priority-out -> storage steals everything, C starved.
        {
            let (reg, _buf, store) = registry(buf_limit);
            let mut seg = build_router_storage(false, store).build_with_registry(&reg);
            run(&mut seg, WARMUP, &reg);
            let (s0, c0) = (count(&seg, 1, X), count(&seg, 2, Y));
            run(&mut seg, WINDOW, &reg);
            let (s1, c1) = (count(&seg, 1, X), count(&seg, 2, Y));
            run(&mut seg, WINDOW, &reg);
            let (s2, c2) = (count(&seg, 1, X), count(&seg, 2, Y));
            assert_steady("fx6 pri S", s1 - s0, s2 - s1);
            eprintln!("FX6 buf={buf_limit} priority: S={} C={}", s1 - s0, c1 - c0);
            assert!(
                (s1 - s0 - FULL).abs() <= FULL / 8,
                "priority->storage takes ~1/t: {}",
                s1 - s0
            );
            assert!(
                c1 - c0 <= 4,
                "C STARVED to ~0 by priority->storage: {}",
                c1 - c0
            );
            let _ = c2;
        }
        // round-robin twin: split ~0.5/0.5.
        {
            let (reg, _buf, store) = registry(buf_limit);
            let mut seg = build_router_storage(true, store).build_with_registry(&reg);
            run(&mut seg, WARMUP, &reg);
            let (s0, c0) = (count(&seg, 1, X), count(&seg, 2, Y));
            run(&mut seg, WINDOW, &reg);
            let (s1, c1) = (count(&seg, 1, X), count(&seg, 2, Y));
            run(&mut seg, WINDOW, &reg);
            let (s2, c2) = (count(&seg, 1, X), count(&seg, 2, Y));
            assert_steady("fx6 rr S", s1 - s0, s2 - s1);
            assert_steady("fx6 rr C", c1 - c0, c2 - c1);
            eprintln!(
                "FX6 buf={buf_limit} round-robin: S={} C={}",
                s1 - s0,
                c1 - c0
            );
            assert!(
                (s1 - s0 - HALF).abs() <= HALF / 3,
                "rr storage branch ~0.5/t: {}",
                s1 - s0
            );
            assert!(
                (c1 - c0 - HALF).abs() <= HALF / 3,
                "rr consumer branch ~0.5/t: {}",
                c1 - c0
            );
        }
    }
}

// =============================================================================
// Sub-rate multi-branch fixtures — the admitted envelope.
//
// Each branch's consumer demand here (0.2-0.25/t) sits well below the
// producer's rate and the belt rate, so the shapes exercise the
// demand-adaptive split without any branch saturating. These fixtures measure
// that priority-bearing shapes behave like their all-round-robin twins — the
// empirical ground for admitting priority *inputs* with no dedicated input
// rule. A divergence here is a design contingency, not a test to relax: it
// would mean the compile-eligibility envelope is unsound and the rule set
// must tighten with the measurement as evidence.
// =============================================================================

/// Half the window's belt rate (~0.5/t worth of items). The sub-rate branches
/// below (0.2-0.25/t demand) must stay comfortably under this line — a branch
/// exceeding it would mean the demand-adaptive split misattributed flow, since
/// each branch's consumer can never take more than its own demand.
const CAP_PER_WINDOW: i64 = WINDOW as i64 / 2;

/// (a) Balanced mixed-kind merger, sub-rate: P_a (item A) via a **priority**
/// input, P_b (item B) via a round-robin input, merged into one sink. Each lane
/// supplies 0.2/t — well below the shared output's belt rate, so the merge
/// output is never contended. Distinct items reveal each lane at the sink. The
/// all-RR twin (both inputs round-robin) is the baseline. Returns (item_A, item_B).
fn measure_merger_lanes(pri_a: bool, buf_limit: u16) -> (i64, i64) {
    let in_a = if pri_a {
        RouterPortKind::Priority
    } else {
        RouterPortKind::RoundRobin
    };
    let (reg, _buf, store) = registry(buf_limit);
    let mut seg = SegmentBuilder::new()
        .factory(FactoryBuilder::source(A, 1, 5)) // f0 P_a 0.2/t
        .factory(FactoryBuilder::source(B, 1, 5)) // f1 P_b 0.2/t
        .storage(4000, store) // s0 merged sink
        .edge(EdgeSpec::to_router(Endpoint::factory(0), 0, in_a))
        .edge(EdgeSpec::to_router(
            Endpoint::factory(1),
            0,
            RouterPortKind::RoundRobin,
        ))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::RoundRobin,
            Endpoint::storage(0),
        ))
        .build_with_registry(&reg);
    run(&mut seg, WARMUP, &reg);
    let (a0, b0) = (count(&seg, 0, A), count(&seg, 0, B));
    run(&mut seg, WINDOW, &reg);
    (count(&seg, 0, A) - a0, count(&seg, 0, B) - b0)
}

#[test]
fn ext_merger_mixed_kind_within_cap_has_lane_parity() {
    let expect = WINDOW as i64 / 5; // 0.2/t per lane
    for buf in [UNLIMITED, FINITE] {
        let (a_pri, b_pri) = measure_merger_lanes(true, buf); // mixed: pri-in + rr-in
        let (a_rr, b_rr) = measure_merger_lanes(false, buf); // all-rr twin
        eprintln!("EXT-a merger buf={buf}: mixed A={a_pri} B={b_pri} | rr A={a_rr} B={b_rr}");
        let tol = expect / 5 + 4;
        // Lane parity within the mixed merger: a priority input does NOT starve
        // the round-robin lane when the shared output is uncontended (both lanes
        // within cap). This is the witness grounding "no dedicated priority-input
        // rule". CONTINGENCY: if these diverge, the input class needs its own
        // rule — halt and report.
        assert!(
            (a_pri - b_pri).abs() <= tol,
            "mixed-kind merger lanes at parity: A(pri-in)={a_pri} B(rr-in)={b_pri}"
        );
        // ...and the mixed merger matches its all-RR twin, lane for lane.
        assert!(
            (a_pri - a_rr).abs() <= tol,
            "mixed A matches rr twin: {a_pri} vs {a_rr}"
        );
        assert!(
            (b_pri - b_rr).abs() <= tol,
            "mixed B matches rr twin: {b_pri} vs {b_rr}"
        );
        for (label, v) in [("mixed A", a_pri), ("mixed B", b_pri)] {
            assert!(
                (v - expect).abs() <= tol,
                "{label} lane ~0.2/t: {v} (expect ~{expect})"
            );
        }
    }
}

/// (b)/(c) shared body: one producer (1/t) → router → three **consumer**
/// branches (each cycle 4 ⇒ demand 0.25/t, well below the producer and belt
/// rates), each consumer emptying into its own output storage. Consumer
/// branches (not storages) are what the flow model attributes flow to, and the
/// FINITE buffers give the back-pressure the admitted envelope requires.
/// `kinds` selects each output port's kind. Returns
/// (branch0, branch1, branch2, aggregate) of the per-branch delivered deltas.
fn measure_three_branch_split(kinds: [RouterPortKind; 3]) -> (i64, i64, i64, i64) {
    let (reg, _buf, store) = registry(FINITE);
    let mut seg = SegmentBuilder::new()
        .factory(producer(F1)) // f0 producer 1/t
        .factory(consumer(Y, 4)) // f1 branch-0 consumer, 0.25/t
        .factory(consumer(Z, 4)) // f2 branch-1 consumer, 0.25/t
        .factory(consumer(A, 4)) // f3 branch-2 consumer, 0.25/t
        .storage_with_items(store, F1, 60000) // s0 fuel
        .storage(8000, store) // s1 branch-0 out
        .storage(8000, store) // s2 branch-1 out
        .storage(8000, store) // s3 branch-2 out
        .edge(EdgeSpec::storage_to_factory(0, 0, 0))
        .edge(EdgeSpec::to_router(
            Endpoint::factory(0),
            0,
            RouterPortKind::Priority,
        ))
        .edge(EdgeSpec::from_router(
            0,
            kinds[0],
            Endpoint::factory_port(1, 0),
        ))
        .edge(EdgeSpec::from_router(
            0,
            kinds[1],
            Endpoint::factory_port(2, 0),
        ))
        .edge(EdgeSpec::from_router(
            0,
            kinds[2],
            Endpoint::factory_port(3, 0),
        ))
        .connect_factory_to_storage(1, 1)
        .connect_factory_to_storage(2, 2)
        .connect_factory_to_storage(3, 3)
        .build_with_registry(&reg);
    run(&mut seg, WARMUP, &reg);
    let (b0, c0, d0) = (count(&seg, 1, Y), count(&seg, 2, Z), count(&seg, 3, A));
    run(&mut seg, WINDOW, &reg);
    let (br0, br1, br2) = (
        count(&seg, 1, Y) - b0,
        count(&seg, 2, Z) - c0,
        count(&seg, 3, A) - d0,
    );
    (br0, br1, br2, br0 + br1 + br2)
}

/// Assert a priority splitter's three branches match its all-RR twin: equal
/// aggregate (no priority-specific degradation — the design contingency), every
/// branch bounded by its own consumer demand (the demand-adaptive split never
/// over-attributes a sub-rate branch), and no branch starved (self-heal under
/// back-pressure). `label` names the shape for diagnostics.
fn assert_split_matches_rr_twin(label: &str, pri: (i64, i64, i64, i64), rr: (i64, i64, i64, i64)) {
    let (p0, p1, p2, pri_agg) = pri;
    let (r0, r1, r2, rr_agg) = rr;
    eprintln!("{label}: pri [{p0},{p1},{p2}] agg={pri_agg} | rr [{r0},{r1},{r2}] agg={rr_agg}");
    // CONTINGENCY: the priority splitter must not degrade in aggregate below its
    // all-RR twin. Each branch's demand is sub-rate and no target is
    // contended, so the admitted envelope predicts equal delivery on both.
    assert!(
        pri_agg >= rr_agg - (rr_agg / 8 + 4),
        "{label}: priority aggregate {pri_agg} must not degrade below rr twin {rr_agg}"
    );
    let floor = (rr_agg / 3) / 4; // a starved branch would sit near zero
    for (branch, v) in [("b0", p0), ("b1", p1), ("b2", p2)] {
        // A 0.25/t-demand branch can never legitimately carry half the belt
        // rate: exceeding this line would mean the split misattributed flow.
        assert!(
            v <= CAP_PER_WINDOW + CAP_PER_WINDOW / 8,
            "{label} {branch} bounded by its consumer demand: {v} (line ~{CAP_PER_WINDOW})"
        );
        // Self-heal: with finite back-pressure and sub-rate demand, priority
        // never starves a branch (unlike the unlimited-buffer regime).
        assert!(
            v > floor,
            "{label} {branch} not starved: {v} (floor {floor})"
        );
    }
}

#[test]
fn ext_three_branch_priority_splitter_no_aggregate_degradation() {
    use RouterPortKind::{Priority as P, RoundRobin as R};
    // Two priority outputs (in order) + one round-robin sibling.
    let pri = measure_three_branch_split([P, P, R]);
    let rr = measure_three_branch_split([R, R, R]);
    assert_split_matches_rr_twin("EXT-b 3-branch (pri,pri,rr)", pri, rr);
}

#[test]
fn ext_multi_priority_output_splitter_no_aggregate_degradation() {
    use RouterPortKind::{Priority as P, RoundRobin as R};
    // All three outputs priority (multi-priority-output splitter).
    let pri = measure_three_branch_split([P, P, P]);
    let rr = measure_three_branch_split([R, R, R]);
    assert_split_matches_rr_twin("EXT-c multi-pri (pri,pri,pri)", pri, rr);
}
