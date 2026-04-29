//! Simple Pipeline Example
//!
//! Demonstrates a factory network with:
//! - Source → Splitter Router → 4 Transformers → Merger Router → Sink
//! - 32 Hz engine tick rate
//! - Configurable client refresh rate using RenderTick interpolation
//! - Variable belt speeds to maintain 1-slot gaps everywhere
//!
//! Run with: `cargo run --example simple_pipeline`

use std::time::{Duration, Instant};

// Game clients only depend on factory-client. Access factory-core and factory-types
// through its re-exports.
use factory_client::factory_core::utils::builders::{Endpoint, FactoryBuilder, SegmentBuilder};
use factory_client::factory_types::{FactoryId, FactoryRef, SegmentId, WorldId};
use factory_client::{FactoryStatus, NetworkedClient, RenderTick};
use factory_host::ListenHost;

/// Simulation tick rate (Hz).
const TICK_RATE: u16 = 32;

/// Item types.
const ITEM_A: u16 = 1; // Raw material
const ITEM_B: u16 = 2; // Processed output

/// Number of factories in the pipeline (source + 4 transformers + sink).
const FACTORY_COUNT: u16 = 6;

// Note: Using default belt lengths (ITEM_SIZE) via splitter/merger patterns.
// For custom belt speeds, use EdgeSpec::to_router/from_router with .with_belt().

/// Builds the simple pipeline segment. Currently a single stage fan-out/fan-in.
///
/// Layout:
/// ```text
///                    Source (1 A/sec)
///                         │
///                   Splitter Router
///                    ┌─┬─┬─┐
///                    │ │ │ │
///                    ▼ ▼ ▼ ▼
///                Trans 1-4 (A→B)
///                    │ │ │ │
///                    └─┴─┴─┘
///                   Merger Router
///                         │
///                    Sink (1 B/sec)
/// ```
fn main() {
    let segment = SegmentBuilder::new()
        // Factory 0: Source (produces 1 item A every 32 ticks = 1/sec)
        .factory(FactoryBuilder::source(ITEM_A, 1, TICK_RATE))
        // Factories 1-4: Transformers (A→B, 240 ticks each = 0.25/sec throughput)
        .factory(FactoryBuilder::processor(
            vec![(ITEM_A, 1)],
            vec![(ITEM_B, 1)],
            TICK_RATE * 4,
        ))
        .factory(FactoryBuilder::processor(
            vec![(ITEM_A, 1)],
            vec![(ITEM_B, 1)],
            TICK_RATE * 4,
        ))
        .factory(FactoryBuilder::processor(
            vec![(ITEM_A, 1)],
            vec![(ITEM_B, 1)],
            TICK_RATE * 4,
        ))
        .factory(FactoryBuilder::processor(
            vec![(ITEM_A, 1)],
            vec![(ITEM_B, 1)],
            TICK_RATE * 4,
        ))
        // Factory 5: Sink (consumes 1 item B every 32 ticks = 1/sec)
        .factory(FactoryBuilder::sink(vec![(ITEM_B, 1)], TICK_RATE))
        // Router 0: Splitter (Source → 4 transformers, round-robin)
        .splitter(Endpoint::factory(0), 0, (1..=4).map(Endpoint::factory))
        // Router 1: Merger (4 transformers → Sink)
        .merger((1..=4).map(Endpoint::factory), 1, Endpoint::factory(5))
        .build();

    let mut client = ListenHost::new();
    // ListenHost::new auto-allocates a single starting world at WorldId(0).
    let world = WorldId(0);
    let segment_id = client.add_segment(world, segment).unwrap();

    // Timing configuration
    let tick_duration = Duration::from_secs_f64(1.0 / TICK_RATE as f64);
    let stats_interval = Duration::from_secs(1);

    let start = Instant::now();
    let mut next_tick = start;
    let mut last_stats = start;
    let mut tick_count: u32 = 0;

    println!("Single stage fan out fan in pipeline example");
    println!("========================");
    println!("Tick rate: {} Hz", TICK_RATE);
    println!("Source: 1 item A per second");
    println!("Transformers: 4x A→B (0.25 items/sec each)");
    println!("Sink: 1 item B per second");
    println!();

    loop {
        let now = Instant::now();

        // Run simulation at 32 Hz
        while now >= next_tick {
            client.tick(vec![]);
            tick_count += 1;
            next_tick += tick_duration;
        }

        // Calculate RenderTick for interpolation (demonstrates sub-tick rendering)
        let elapsed = now.duration_since(next_tick - tick_duration);
        let fraction = (elapsed.as_secs_f32() / tick_duration.as_secs_f32()).min(1.0);
        let _render_tick = RenderTick::new(tick_count, fraction);

        // In a real game engine, you would query belt/factory caches here:
        // let mut scratch: Vec<u32> = Vec::new();
        // let view = client.render_view();
        // for belt_id in belt_ids {
        //     if let Some(entry) = view.belt_cache(segment_id).and_then(|c| c.get(belt_id)) {
        //         let distances = entry.distances_into(render_tick, &mut scratch);
        //         // Render items at interpolated positions...
        //     }
        // }

        // Periodic stats output
        if now.duration_since(last_stats) >= stats_interval {
            print_stats(client.client(), segment_id, tick_count);
            last_stats = now;

            // Run for 10 seconds then exit
            if tick_count >= u32::from(TICK_RATE) * 10 {
                println!(
                    "\nExample complete. Ran for 10 seconds ({} ticks).",
                    tick_count
                );
                break;
            }
        }

        // Sleep to avoid busy-waiting (in a real game, this would be the frame budget)
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// Prints statistics about the current state of the pipeline using NetworkedClient APIs.
fn print_stats(client: &NetworkedClient, segment_id: SegmentId, tick: u32) {
    // ListenHost wraps a standalone client which allocates WorldId(0).
    let world = WorldId(0);
    let w = client.world(world).unwrap();
    let factory_count = w.factory_count(segment_id).unwrap_or(0);
    let belt_count = w.belt_count(segment_id).unwrap_or(0);

    // Check factory states via client API
    let mut in_cycle = 0u32;
    let mut waiting = 0u32;
    for i in 0..FACTORY_COUNT {
        let factory_ref = FactoryRef::new(segment_id, FactoryId::new(i));
        if let Some(status) = w.factory_status(factory_ref) {
            match status {
                FactoryStatus::InCycle => in_cycle += 1,
                FactoryStatus::WaitingForInputs | FactoryStatus::OutputsFull => waiting += 1,
                _ => {}
            }
        }
    }

    let elapsed_secs = tick as f64 / TICK_RATE as f64;
    let source_produced = tick / u32::from(TICK_RATE);

    println!(
        "t={:.1}s (tick {}): factories={}, belts={} | in_cycle={}, waiting={} | ~{} produced",
        elapsed_secs, tick, factory_count, belt_count, in_cycle, waiting, source_produced
    );
}
