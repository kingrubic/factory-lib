//! Router post-route self-wake behavior: the router re-arms itself for the
//! next tick on every routed tick. Requires `pub(crate)` access to the
//! connection-buffer occupancy probes (`input_stack_has_item` /
//! `output_stack_is_empty`) and the `#[cfg(test)]` seeding primitives
//! (`SegmentMutation::{buffer_stack_put, wake_router, wake_belt}`) to inspect
//! and drive the router's single-stack buffers between ticks.
//!
//! The self-wake breaks the parity phase-lock a one-item feed belt otherwise
//! imposes (a feed belt that holds one item at a time only re-pushes into the
//! router input on the alternate tick parity, halving the router's duty cycle).
//! It fires only after a successful route, so a blocked router does not
//! busy-wait: it decays to sleep and relies on the drain belt's
//! `space_newly_at_back` transition to resume.

use crate::logistics::{SlotLimitConfig, SlotLimitConfigRegistry, Stack, StackSizeConfig};
use crate::utils::WakeableArrays;
use crate::utils::builders::{EdgeSpec, Endpoint, FactoryBuilder, RouterPortKind, SegmentBuilder};
use crate::world::Segment;
use factory_types::{
    BeltId, ConnectionBufferId, ItemType, RouterId, SlotLimitConfigId, TICK_NEVER,
};

const X: ItemType = 1;
const Y: ItemType = 2;
const A: ItemType = 4;
const B: ItemType = 5;
// Fuel item + producer helper are only exercised by the wake-trace fixtures.
#[cfg(feature = "wake-trace")]
const F1: ItemType = 10;

fn registry() -> (SlotLimitConfigRegistry, SlotLimitConfigId) {
    let mut r = SlotLimitConfigRegistry::new();
    let store = r.add(SlotLimitConfig::new(u16::MAX));
    (r, store)
}

fn run(seg: &mut Segment, ticks: u32, reg: &SlotLimitConfigRegistry) {
    let cfg = StackSizeConfig::default();
    for _ in 0..ticks {
        seg.prepare_sync_bitmaps();
        seg.run(&[], &cfg, reg);
    }
}

fn item_count(seg: &Segment, storage_idx: usize, item: ItemType) -> i64 {
    seg.storages()[storage_idx].item_count(item) as i64
}

#[cfg(feature = "wake-trace")]
fn producer() -> FactoryBuilder {
    FactoryBuilder::processor(vec![(F1, 1)], vec![(X, 1)], 1)
}

// =============================================================================
// Decay: after the source drains, the router winds down promptly and sleeps
// (`wake_at_tick == TICK_NEVER`) — the self-wake fires only after a successful
// route, so once no input arrives the router early-returns, arms nothing, and
// stops running. No busy-wait: it does not keep executing on the dead ticks.
// =============================================================================

/// storage(K items) -> belt -> R(rr/rr, single output) -> belt -> dest storage.
/// The default belt length (`ITEM_SIZE`) holds one item at a time. A storage
/// source has no internal buffering, so once it empties only the item on the
/// belt remains in flight — a clean terminal.
fn build_drain_shape(reg: &SlotLimitConfigRegistry, store: SlotLimitConfigId, k: u16) -> Segment {
    SegmentBuilder::new()
        .storage_with_items(store, X, k) // s0 source
        .storage(10_000, store) // s1 dest
        .edge(EdgeSpec::to_router(
            Endpoint::storage(0),
            0,
            RouterPortKind::RoundRobin,
        ))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::RoundRobin,
            Endpoint::storage(1),
        ))
        .build_with_registry(reg)
}

#[test]
fn router_flow_stop_decays_to_sleep() {
    let (reg, store) = registry();
    const K: u16 = 40;
    let mut seg = build_drain_shape(&reg, store, K);
    let rid = RouterId::new(0);

    let cfg = StackSizeConfig::default();
    const TAIL: u32 = 100;
    let total_ticks = K as u32 + 200;
    // Router executions once the source storage is empty (only the last belt
    // item + the trailing no-op remain), and in the final TAIL ticks (must be
    // zero — a busy-wait would keep the router running on the dead ticks).
    let mut runs_after_source_empty = 0u32;
    let mut runs_in_tail = 0u32;
    for t in 0..total_ticks {
        let source_empty_before = item_count(&seg, 0, X) == 0;
        seg.prepare_sync_bitmaps();
        seg.run(&[], &cfg, &reg);
        let ran = seg.executed_routers_bitmap().get(rid.idx());
        if ran && source_empty_before {
            runs_after_source_empty += 1;
        }
        if ran && t >= total_ticks - TAIL {
            runs_in_tail += 1;
        }
    }

    let delivered = item_count(&seg, 1, X);
    eprintln!(
        "DECAY: delivered={delivered}/{K} runs_after_source_empty={runs_after_source_empty} \
         runs_in_tail={runs_in_tail} final_wake={:?}",
        seg.router_arrays().get_wake_at_tick(rid)
    );

    assert_eq!(
        delivered, K as i64,
        "all items drain to dest (conservation)"
    );
    // Once the source is empty only the few in-flight belt items remain; each
    // arrives with a gap (a trickle flow stop) and routes with one trailing
    // no-op. The router winds down within a handful of ticks — it does not spin.
    assert!(
        runs_after_source_empty <= 5,
        "router winds down promptly after source exhaustion (a couple in-flight \
         routes + one trailing no-op each): {runs_after_source_empty}"
    );
    assert_eq!(
        runs_in_tail, 0,
        "router does not busy-wait after the flow stops: {runs_in_tail} tail runs"
    );
    assert_eq!(
        seg.router_arrays().get_wake_at_tick(rid),
        TICK_NEVER,
        "router sleeps after the flow stops (no busy-wait)"
    );
}

// =============================================================================
// Controlled single route: a router given exactly one item routes it and arms
// ITS OWN wake for the next tick. With no producer to push it, the self-wake is
// the only thing that could schedule the router — so the router's slot reading
// `route_tick + 1` after the route directly witnesses the self-wake. It then
// finds no further input and decays to sleep — no busy-wait.
// =============================================================================

#[test]
fn router_arms_self_wake_after_route_then_sleeps() {
    let (reg, store) = registry();
    let mut seg = SegmentBuilder::new()
        .storage(10_000, store) // s0 source (empty; seeded directly)
        .storage(10_000, store) // s1 dest
        .edge(EdgeSpec::to_router(
            Endpoint::storage(0),
            0,
            RouterPortKind::RoundRobin,
        ))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::RoundRobin,
            Endpoint::storage(1),
        ))
        .build_with_registry(&reg);
    let rid = RouterId::new(0);
    let input = seg.router_arrays().rr_input_connections(rid)[0];

    // Seed one item into the router input and wake only the router. No belt is
    // woken this tick, so nothing but the route itself can arm the router.
    seed_input(&mut seg, input, X);
    let route_tick = seg.current_tick() + 1;
    {
        let mut m = seg.begin_mutation();
        m.wake_router(rid, route_tick);
    }

    let cfg = StackSizeConfig::default();
    seg.prepare_sync_bitmaps();
    seg.run(&[], &cfg, &reg);
    eprintln!(
        "SELFWAKE: after route at t={} router wake={:?}",
        seg.current_tick(),
        seg.router_arrays().get_wake_at_tick(rid)
    );
    assert!(
        seg.executed_routers_bitmap().get(rid.idx()),
        "router ran the route tick"
    );
    assert_eq!(
        seg.router_arrays().get_wake_at_tick(rid),
        seg.current_tick() + 1,
        "a successful route arms the router's own wake for the next tick"
    );

    // With no further input the self-woken next tick is a no-op and the router
    // decays to sleep — it does not busy-wait.
    run(&mut seg, 20, &reg);
    assert_eq!(item_count(&seg, 1, X), 1, "the one item is delivered");
    assert_eq!(
        seg.router_arrays().get_wake_at_tick(rid),
        TICK_NEVER,
        "the router sleeps once no more input arrives"
    );
}

// =============================================================================
// Jam: a router whose single output is saturated by a slow consumer does NOT
// re-run every tick (no busy-wait). It sleeps while blocked and resumes only
// when the drain belt frees back-space (`space_newly_at_back`), so its
// execution count over a saturated window is bounded by the consumer's drain
// rate, not the tick count.
// =============================================================================

#[test]
fn router_jammed_output_sleeps_and_recovers() {
    // A finite connection cap makes the slow consumer's input back-pressure,
    // and a passive *storage* source (not a producer factory) means nothing
    // pushes the router input every tick — so any every-tick running would be a
    // self-wake busy-wait, not push traffic.
    let mut r = SlotLimitConfigRegistry::new();
    let _cap = r.add(SlotLimitConfig::new(2)); // config 0: tight connection cap
    let store = r.add(SlotLimitConfig::new(u16::MAX)); // config 1: storages
    let reg = r;
    const SLOW: u16 = 50; // consumer drains ~1 item / 50 ticks
    let mut seg = SegmentBuilder::new()
        .storage_with_items(store, X, 200) // s0 source (passive; no per-tick push)
        .factory(FactoryBuilder::processor(vec![(X, 1)], vec![(Y, 1)], SLOW)) // f0 slow consumer
        .storage(10_000, store) // s1 consumer out
        .edge(EdgeSpec::to_router(
            Endpoint::storage(0),
            0,
            RouterPortKind::RoundRobin,
        ))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::RoundRobin,
            Endpoint::factory_port(0, 0),
        ))
        .connect_factory_to_storage(0, 1)
        .build_with_registry(&reg);
    let rid = RouterId::new(0);

    // Warm until the consumer input saturates and the chain jams.
    run(&mut seg, 300, &reg);

    // Over a long saturated window, count how often the router runs. A
    // busy-wait would run it every tick; the self-wake fires only after a
    // successful route, so it runs only on the ticks the slow consumer frees
    // output space (plus one trailing no-op each recovery).
    let cfg = StackSizeConfig::default();
    const WINDOW: u32 = 1000;
    let mut router_runs = 0u32;
    let mut saw_deep_sleep = false;
    for _ in 0..WINDOW {
        seg.prepare_sync_bitmaps();
        seg.run(&[], &cfg, &reg);
        if seg.executed_routers_bitmap().get(rid.idx()) {
            router_runs += 1;
        } else if seg.router_arrays().get_wake_at_tick(rid) == TICK_NEVER {
            // A tick where the router neither ran nor is scheduled: it is
            // genuinely asleep mid-jam, not busy-waiting.
            saw_deep_sleep = true;
        }
    }
    let delivered = item_count(&seg, 1, Y);
    eprintln!(
        "JAM: router_runs={router_runs}/{WINDOW} delivered={delivered} deep_sleep={saw_deep_sleep}"
    );

    // Recovery happens: the consumer keeps draining across the window.
    assert!(
        delivered > 0,
        "consumer keeps draining (recovery via back-space)"
    );
    // No busy-wait: runs are bounded by the drain rate (~2 per freed item),
    // nowhere near every tick.
    assert!(
        router_runs < WINDOW / 4,
        "router does not busy-wait while jammed: ran {router_runs}/{WINDOW}"
    );
    assert!(
        saw_deep_sleep,
        "router is genuinely asleep on jammed ticks (wake == TICK_NEVER)"
    );
}

// =============================================================================
// Multi-input retry: a router with a buffered second input routes it on the
// next tick via the self-wake, with no fresh traffic on the first input.
// =============================================================================

/// Two round-robin inputs -> R -> one round-robin output, all endpoints
/// storages so the buffers are directly seedable and drain to distinct sinks.
fn build_two_input(reg: &SlotLimitConfigRegistry, store: SlotLimitConfigId) -> Segment {
    SegmentBuilder::new()
        .storage(10_000, store) // s0 source A (kept empty; seeded directly)
        .storage(10_000, store) // s1 source B (kept empty; seeded directly)
        .storage(10_000, store) // s2 dest
        .edge(EdgeSpec::to_router(
            Endpoint::storage(0),
            0,
            RouterPortKind::RoundRobin,
        ))
        .edge(EdgeSpec::to_router(
            Endpoint::storage(1),
            0,
            RouterPortKind::RoundRobin,
        ))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::RoundRobin,
            Endpoint::storage(2),
        ))
        .build_with_registry(reg)
}

fn seed_input(seg: &mut Segment, conn: ConnectionBufferId, item: ItemType) {
    let mut m = seg.begin_mutation();
    assert!(
        m.buffer_stack_put(conn, Stack::new(item, 1)),
        "seed input buffer"
    );
}

fn inputs_holding(seg: &Segment, inputs: &[ConnectionBufferId]) -> usize {
    inputs
        .iter()
        .filter(|&&c| seg.connection_buffers().input_stack_has_item(c))
        .count()
}

#[test]
fn router_multi_input_second_input_routes_next_tick() {
    let (reg, store) = registry();
    let mut seg = build_two_input(&reg, store);
    let rid = RouterId::new(0);
    let inputs: Vec<ConnectionBufferId> = seg.router_arrays().rr_input_connections(rid).to_vec();
    assert_eq!(inputs.len(), 2, "two router inputs");

    // Seed one item into each input. The source storages are empty, so there is
    // no ongoing input traffic — the only thing that can re-run the router after
    // its first route is its own self-wake. Wake the router and the drain belt
    // for the next tick so the output is cleared each tick (the drain cadence a
    // flowing system already has).
    seed_input(&mut seg, inputs[0], A);
    seed_input(&mut seg, inputs[1], B);
    let nt = seg.current_tick() + 1;
    let n_belts = seg.belts().len();
    {
        let mut m = seg.begin_mutation();
        m.wake_router(rid, nt);
        for i in 0..n_belts {
            m.wake_belt(BeltId::new(i as u16), nt);
        }
    }

    let cfg = StackSizeConfig::default();
    // Tick 1: router routes one input (single output holds one), self-wakes;
    // the drain belt clears the output the same tick.
    seg.prepare_sync_bitmaps();
    seg.run(&[], &cfg, &reg);
    let inputs_left_t1 = inputs_holding(&seg, &inputs);

    // Tick 2: the buffered second input routes via the self-wake — no fresh
    // traffic on either source.
    seg.prepare_sync_bitmaps();
    seg.run(&[], &cfg, &reg);
    let inputs_left_t2 = inputs_holding(&seg, &inputs);

    // Let the output belt carry both items to the dest.
    run(&mut seg, 10, &reg);
    let delivered = item_count(&seg, 2, A) + item_count(&seg, 2, B);

    eprintln!(
        "MULTI: inputs_left t1={inputs_left_t1} t2={inputs_left_t2} \
         dest A={} B={}",
        item_count(&seg, 2, A),
        item_count(&seg, 2, B)
    );
    assert_eq!(
        inputs_left_t1, 1,
        "first tick routes one input, leaves the other buffered"
    );
    assert_eq!(
        inputs_left_t2, 0,
        "second input routes on the very next tick via the self-wake"
    );
    assert_eq!(delivered, 2, "both A and B reach the dest");
    assert!(
        item_count(&seg, 2, A) == 1 && item_count(&seg, 2, B) == 1,
        "both distinct items delivered"
    );
}

// =============================================================================
// Multi-input retry boundary: if the single output is still full at the retry
// tick, the self-wake burns (routes nothing, arms nothing) and the buffered
// input stays dormant until the next feed/drain event — the same dormancy the
// pre-self-wake router had. Documents the boundary, not a regression.
// =============================================================================

#[test]
fn router_multi_input_retry_dormant_when_output_full() {
    let (reg, store) = registry();
    let mut seg = build_two_input(&reg, store);
    let rid = RouterId::new(0);
    let inputs: Vec<ConnectionBufferId> = seg.router_arrays().rr_input_connections(rid).to_vec();
    let outputs: Vec<ConnectionBufferId> = seg.router_arrays().rr_output_connections(rid).to_vec();
    assert_eq!(outputs.len(), 1, "single output");

    // Seed both inputs AND pre-fill the single output so it is already full. Do
    // NOT wake the drain belt, so the output stays full at the retry tick.
    seed_input(&mut seg, inputs[0], A);
    seed_input(&mut seg, inputs[1], B);
    let nt = seg.current_tick() + 1;
    {
        let mut m = seg.begin_mutation();
        assert!(
            m.buffer_stack_put(outputs[0], Stack::new(X, 1)),
            "prefill output"
        );
        m.wake_router(rid, nt);
    }

    let cfg = StackSizeConfig::default();
    // Router is due but the output is full: it routes nothing and arms nothing.
    seg.prepare_sync_bitmaps();
    seg.run(&[], &cfg, &reg);

    eprintln!(
        "BOUNDARY: inputs_left={} router_wake={:?}",
        inputs_holding(&seg, &inputs),
        seg.router_arrays().get_wake_at_tick(rid)
    );
    assert_eq!(
        inputs_holding(&seg, &inputs),
        2,
        "output full: nothing routed"
    );
    assert_eq!(
        seg.router_arrays().get_wake_at_tick(rid),
        TICK_NEVER,
        "a fully-blocked router arms no self-wake (no busy-wait) — the buffered \
         inputs stay dormant until a feed/drain event, matching pre-self-wake behavior"
    );
}

// =============================================================================
// Wake-trace containment: in the locked single-output shape the router is due
// every tick (full duty); in a saturated groove the self-wake is pre-empted by
// the feed-belt push wake (min-wins) and records nothing beyond the push wakes.
// =============================================================================

#[cfg(feature = "wake-trace")]
mod wake_trace_containment {
    use super::*;
    use crate::utils::wake_trace::{self, WakeKind};

    /// Drives `ticks` steps, keeping the wake-trace recorder's ambient tick in
    /// step with the segment (the orchestrator does this in production), and
    /// returns `(ticks_with_a_router_record, total_router_records)`. The total
    /// distinguishes "woken once per tick" from "woken by two sources per
    /// tick" — the discriminator for min-wins pre-emption, which an
    /// any-record-per-tick count alone cannot see.
    fn count_router_wakes(
        seg: &mut Segment,
        reg: &SlotLimitConfigRegistry,
        ticks: u32,
    ) -> (u32, u32) {
        let cfg = StackSizeConfig::default();
        let mut router_wake_ticks = 0u32;
        let mut router_wake_records = 0u32;
        for _ in 0..ticks {
            let bucket = seg.current_tick() + 1;
            wake_trace::set_current_tick(bucket);
            seg.prepare_sync_bitmaps();
            seg.run(&[], &cfg, reg);
            let records = wake_trace::events_at(bucket)
                .iter()
                .filter(|&&(kind, _, _)| kind == WakeKind::Router as u8)
                .count() as u32;
            if records > 0 {
                router_wake_ticks += 1;
            }
            router_wake_records += records;
        }
        (router_wake_ticks, router_wake_records)
    }

    /// Single-output, one-item feed belt: producer 1/t -> R -> consumer 1/t.
    fn build_single_output(reg: &SlotLimitConfigRegistry, store: SlotLimitConfigId) -> Segment {
        SegmentBuilder::new()
            .factory(producer())
            .factory(FactoryBuilder::processor(vec![(X, 1)], vec![(Y, 1)], 1))
            .storage_with_items(store, F1, 60_000)
            .storage(10_000, store)
            .edge(EdgeSpec::storage_to_factory(0, 0, 0))
            .edge(EdgeSpec::to_router(
                Endpoint::factory(0),
                0,
                RouterPortKind::RoundRobin,
            ))
            .edge(EdgeSpec::from_router(
                0,
                RouterPortKind::RoundRobin,
                Endpoint::factory_port(1, 0),
            ))
            .connect_factory_to_storage(1, 1)
            .build_with_registry(reg)
    }

    /// Two-output groove twin: the second branch drains into its own storage so
    /// the router always has output slack and routes every tick under today's
    /// push wakes alone — the self-wake is always pre-empted.
    fn build_two_output(reg: &SlotLimitConfigRegistry, store: SlotLimitConfigId) -> Segment {
        SegmentBuilder::new()
            .factory(producer())
            .factory(FactoryBuilder::processor(vec![(X, 1)], vec![(Y, 1)], 1))
            .storage_with_items(store, F1, 60_000)
            .storage(10_000, store)
            .storage(10_000, store)
            .edge(EdgeSpec::storage_to_factory(0, 0, 0))
            .edge(EdgeSpec::to_router(
                Endpoint::factory(0),
                0,
                RouterPortKind::RoundRobin,
            ))
            .edge(EdgeSpec::from_router(
                0,
                RouterPortKind::RoundRobin,
                Endpoint::factory_port(1, 0),
            ))
            .edge(EdgeSpec::from_router(
                0,
                RouterPortKind::RoundRobin,
                Endpoint::storage(2),
            ))
            .connect_factory_to_storage(1, 1)
            .build_with_registry(reg)
    }

    const WINDOW: u32 = 200;

    #[test]
    fn locked_shape_router_woken_every_tick() {
        let (reg, store) = registry();
        let mut seg = build_single_output(&reg, store);
        // Warm into steady state (the self-wake has broken the phase-lock).
        run(&mut seg, 200, &reg);
        wake_trace::reset();
        let (ticks, _records) = count_router_wakes(&mut seg, &reg, WINDOW);
        eprintln!("WAKE-TRACE locked: router-wake ticks {ticks}/{WINDOW}");
        // Full duty: a Router wake is recorded essentially every tick. Neutering
        // the self-wake drops the router back to the half-duty phase-lock, so
        // this count collapses to ~WINDOW/2 and the assertion fails.
        assert!(
            ticks >= WINDOW - WINDOW / 10,
            "locked-shape router is due every tick (full duty): {ticks}/{WINDOW}"
        );
    }

    #[test]
    fn groove_shape_no_extra_router_wake() {
        let (reg, store) = registry();
        let mut seg = build_two_output(&reg, store);
        run(&mut seg, 200, &reg);
        wake_trace::reset();
        let (ticks, records) = count_router_wakes(&mut seg, &reg, WINDOW);
        eprintln!("WAKE-TRACE groove: router-wake ticks {ticks}/{WINDOW}, records {records}");
        // The groove is already push-driven every tick; the self-wake targets a
        // slot a same-tick feed-belt push wake already advanced, so it records
        // nothing extra (min-wins pre-emption). Exactly one Router wake record
        // per tick, no more — unchanged from the pre-self-wake behavior. The
        // record count is the containment discriminator: a self-wake that were
        // NOT pre-empted would record a second Router wake on every tick.
        assert_eq!(
            ticks, WINDOW,
            "groove router woken by the push chain every tick"
        );
        assert_eq!(
            records, WINDOW,
            "exactly one Router wake record per groove tick — the self-wake is \
             pre-empted (min-wins) and records nothing extra"
        );
    }
}
