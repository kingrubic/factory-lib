//! Execution-level cadence of the single-output router: in the previously
//! phase-locked shape (a one-item feed belt) the router now fires on *every*
//! tick in steady state. The router re-arms itself after each route, so it no
//! longer lands on the dead parity where it burns a woken tick on a still-full
//! output. This is the execution-bitmap witness of the throughput pin's ~1/t
//! result (`router_priority_p0::router_branch_throughput_full_duty`).

use factory_core::logistics::{SlotLimitConfig, SlotLimitConfigRegistry, StackSizeConfig};
use factory_core::utils::builders::{
    EdgeSpec, Endpoint, FactoryBuilder, RouterPortKind, SegmentBuilder,
};
use factory_core::world::Segment;
use factory_types::{ItemType, RouterId, SlotLimitConfigId};

const X: ItemType = 1;
const Y: ItemType = 2;
const F1: ItemType = 10;

fn registry() -> (SlotLimitConfigRegistry, SlotLimitConfigId) {
    let mut r = SlotLimitConfigRegistry::new();
    let store = r.add(SlotLimitConfig::new(u16::MAX));
    (r, store)
}

fn count(seg: &Segment, idx: usize, item: ItemType) -> i64 {
    seg.storages()[idx].item_count(item) as i64
}

/// producer 1/t -> belt(one item) -> R(1 in / 1 out) -> belt -> consumer 1/t.
fn build_single_output(store: SlotLimitConfigId) -> SegmentBuilder {
    SegmentBuilder::new()
        .factory(FactoryBuilder::processor(vec![(F1, 1)], vec![(X, 1)], 1)) // f0 producer
        .factory(FactoryBuilder::processor(vec![(X, 1)], vec![(Y, 1)], 1)) // f1 consumer
        .storage_with_items(store, F1, 60_000) // s0 fuel
        .storage(10_000, store) // s1 consumer out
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
}

#[test]
fn single_output_router_fires_every_tick() {
    let (reg, store) = registry();
    let mut seg: Segment = build_single_output(store).build_with_registry(&reg);
    let rid = RouterId::new(0);
    let cfg = StackSizeConfig::default();

    // Warm into steady state (the self-wake has broken the cold-start phase-lock).
    for _ in 0..200 {
        seg.prepare_sync_bitmaps();
        seg.run(&[], &cfg, &reg);
    }

    const WINDOW: u32 = 200;
    let mut fired = 0u32;
    for _ in 0..WINDOW {
        seg.prepare_sync_bitmaps();
        seg.run(&[], &cfg, &reg);
        if seg.executed_routers_bitmap().get(rid.idx()) {
            fired += 1;
        }
    }
    eprintln!("CADENCE: router fired {fired}/{WINDOW} ticks");
    // Full duty: the router executes every tick. Without the self-wake it would
    // sit in the half-duty phase-lock and fire on only ~WINDOW/2 ticks.
    assert_eq!(
        fired, WINDOW,
        "single-output router fires every tick in steady state (full duty)"
    );
}

/// Duty-cycled sink at the model rate: passive storage source → RR router →
/// consumer(cycle k), with a tight (capacity-1) input slot limit. Each consumer
/// cycle the drain belt jams then unjams and the router's `space_newly_at_back`
/// recovery latch lands a tick or two late — but that transient is bounded, so
/// the delivered rate over a steady window equals the consumer-limited model
/// rate `WINDOW / k` EXACTLY. The router self-wake keeps this consumer-limited
/// (it never *adds* throughput here — the shape is bounded by the consumer, not
/// the wake cadence — so this pin holds with or without the self-wake, unlike
/// the branch-throughput pins; it guards the jam-recovery latch against
/// bleeding sustained throughput).
#[test]
fn duty_cycled_sink_delivers_model_rate() {
    const DC_WARMUP: u32 = 500;
    const DC_WINDOW: u32 = 500;
    for k in [2u16, 5, 10] {
        let mut r = SlotLimitConfigRegistry::new();
        let _cap = r.add(SlotLimitConfig::new(1)); // tight: consumer buffer holds 1
        let store = r.add(SlotLimitConfig::new(u16::MAX));
        let mut seg = SegmentBuilder::new()
            .storage_with_items(store, X, 60_000) // s0 passive source
            .factory(FactoryBuilder::processor(vec![(X, 1)], vec![(Y, 1)], k)) // f0 consumer 1/k
            .storage(100_000, store) // s1 consumer out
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
            .build_with_registry(&r);
        let cfg = StackSizeConfig::default();
        for _ in 0..DC_WARMUP {
            seg.prepare_sync_bitmaps();
            seg.run(&[], &cfg, &r);
        }
        let y0 = count(&seg, 1, Y);
        for _ in 0..DC_WINDOW {
            seg.prepare_sync_bitmaps();
            seg.run(&[], &cfg, &r);
        }
        let delivered = count(&seg, 1, Y) - y0;
        let model = DC_WINDOW as i64 / k as i64;
        eprintln!("DUTY-CYCLE k={k}: delivered={delivered}/{DC_WINDOW}t model={model}");
        assert_eq!(
            delivered, model,
            "k={k}: duty-cycled sink delivers exactly the model rate WINDOW/k \
             (jam-recovery latch costs no sustained throughput)"
        );
    }
}
