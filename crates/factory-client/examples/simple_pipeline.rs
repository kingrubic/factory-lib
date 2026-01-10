//! Diamond Pipeline Example
//!
//! Demonstrates a factory network with:
//! - Source → Splitter Router → 4 Transformers → Merger Router → Sink
//! - 60 Hz engine tick rate
//! - Configurable client refresh rate using RenderTick interpolation
//! - Variable belt speeds to maintain 1-slot gaps everywhere
//!
//! Run with: `cargo run --example diamond_pipeline`

use std::time::{Duration, Instant};

use factory_client::{RenderTick, SinglePlayerGame};
use factory_core::utils::builders::{
    FactoryBuilder, NodeSpec, RouterConnectionKind, RouterEdgeSpec, SegmentBuilder,
};
use factory_core::world::segment::Segment;
use factory_types::{ITEM_SIZE, SegmentId};

/// Simulation tick rate (Hz).
const TICK_RATE: u64 = 60;

/// Item types.
const ITEM_A: u16 = 1; // Raw material
const ITEM_B: u16 = 2; // Processed output

/// Belt speeds (distance units per tick).
/// For 1-slot gap at production rate R items/sec:
///   speed = 2 * ITEM_SIZE * R / TICK_RATE
const FAST_SPEED: u32 = 4; // ~2 slots/sec at 60 Hz (for 1 item/sec flow)
const SLOW_SPEED: u32 = 1; // ~0.5 slots/sec at 60 Hz (for 0.25 items/sec flow)

/// Belt lengths.
const FAST_BELT_LEN: u32 = ITEM_SIZE * 4; // 4 slots (512 units)
const SLOW_BELT_LEN: u32 = ITEM_SIZE * 2; // 2 slots (256 units)

/// Builds the diamond pipeline segment.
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
fn build_segment() -> Segment {
    SegmentBuilder::new()
        // Factory 0: Source (produces 1 item A every 60 ticks = 1/sec)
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
        // Factory 5: Sink (consumes 1 item B every 60 ticks = 1/sec)
        .factory(FactoryBuilder::sink(vec![(ITEM_B, 1)], TICK_RATE))
        // Router 0: Splitter (Source → 4 transformers, round-robin)
        .router_edge(
            RouterEdgeSpec::node_to_router(
                NodeSpec::Factory(0),
                0,
                RouterConnectionKind::PriorityInput,
            )
            .with_belt(FAST_BELT_LEN, FAST_SPEED),
        )
        .router_edge(
            RouterEdgeSpec::router_to_node(0, RouterConnectionKind::RrOutput, NodeSpec::Factory(1))
                .with_belt(SLOW_BELT_LEN, SLOW_SPEED),
        )
        .router_edge(
            RouterEdgeSpec::router_to_node(0, RouterConnectionKind::RrOutput, NodeSpec::Factory(2))
                .with_belt(SLOW_BELT_LEN, SLOW_SPEED),
        )
        .router_edge(
            RouterEdgeSpec::router_to_node(0, RouterConnectionKind::RrOutput, NodeSpec::Factory(3))
                .with_belt(SLOW_BELT_LEN, SLOW_SPEED),
        )
        .router_edge(
            RouterEdgeSpec::router_to_node(0, RouterConnectionKind::RrOutput, NodeSpec::Factory(4))
                .with_belt(SLOW_BELT_LEN, SLOW_SPEED),
        )
        // Router 1: Merger (4 transformers → Sink)
        .router_edge(
            RouterEdgeSpec::node_to_router(NodeSpec::Factory(1), 1, RouterConnectionKind::RrInput)
                .with_belt(SLOW_BELT_LEN, SLOW_SPEED),
        )
        .router_edge(
            RouterEdgeSpec::node_to_router(NodeSpec::Factory(2), 1, RouterConnectionKind::RrInput)
                .with_belt(SLOW_BELT_LEN, SLOW_SPEED),
        )
        .router_edge(
            RouterEdgeSpec::node_to_router(NodeSpec::Factory(3), 1, RouterConnectionKind::RrInput)
                .with_belt(SLOW_BELT_LEN, SLOW_SPEED),
        )
        .router_edge(
            RouterEdgeSpec::node_to_router(NodeSpec::Factory(4), 1, RouterConnectionKind::RrInput)
                .with_belt(SLOW_BELT_LEN, SLOW_SPEED),
        )
        .router_edge(
            RouterEdgeSpec::router_to_node(
                1,
                RouterConnectionKind::PriorityOutput,
                NodeSpec::Factory(5),
            )
            .with_belt(FAST_BELT_LEN, FAST_SPEED),
        )
        .build()
}

fn main() {
    let segment = build_segment();
    let segment_id = SegmentId(0);

    let mut game = SinglePlayerGame::empty();
    game.add_segment(segment_id, segment);

    // Timing configuration
    let tick_duration = Duration::from_secs_f64(1.0 / TICK_RATE as f64);
    let stats_interval = Duration::from_secs(1);

    let start = Instant::now();
    let mut next_tick = start;
    let mut last_stats = start;
    let mut tick_count: u64 = 0;

    println!("Diamond Pipeline Example");
    println!("========================");
    println!("Tick rate: {} Hz", TICK_RATE);
    println!("Source: 1 item A per second");
    println!("Transformers: 4x A→B (0.25 items/sec each)");
    println!("Sink: 1 item B per second");
    println!();

    loop {
        let now = Instant::now();

        // Run simulation at 60 Hz
        while now >= next_tick {
            game.tick();
            tick_count += 1;
            next_tick += tick_duration;
        }

        // Calculate RenderTick for interpolation (demonstrates sub-tick rendering)
        let elapsed = now.duration_since(next_tick - tick_duration);
        let fraction = (elapsed.as_secs_f32() / tick_duration.as_secs_f32()).min(1.0);
        let _render_tick = RenderTick::new(tick_count, fraction);

        // In a real game engine, you would query belt/factory caches here:
        // if let Some(cache) = game.services_mut().belt_cache_mut(segment_id) {
        //     for belt_id in belt_ids {
        //         if let Some(entry) = cache.get_mut(belt_id) {
        //             let distances = entry.distances(render_tick);
        //             // Render items at interpolated positions...
        //         }
        //     }
        // }

        // Periodic stats output
        if now.duration_since(last_stats) >= stats_interval {
            print_stats(&game, segment_id, tick_count);
            last_stats = now;

            // Run for 10 seconds then exit
            if tick_count >= TICK_RATE * 10 {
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

/// Prints statistics about the current state of the pipeline.
fn print_stats(game: &SinglePlayerGame, segment_id: SegmentId, tick: u64) {
    let segment_arc = game.segment(segment_id).unwrap();
    let segment = segment_arc.lock().unwrap();

    // Count items on belts and show per-belt details
    let belt_items: u32 = segment.belts().iter().map(|b| b.item_count() as u32).sum();
    let _belt_count = segment.belts().len();

    // Only show belt details every 5 seconds
    if tick % (TICK_RATE * 5) < TICK_RATE {
        let belt_details: Vec<String> = segment
            .belts()
            .iter()
            .enumerate()
            .map(|(i, b)| {
                format!(
                    "b{}:{}items,len={},spd={}",
                    i,
                    b.item_count(),
                    b.length(),
                    b.speed()
                )
            })
            .collect();
        println!("              Belt details: {}", belt_details.join(" | "));
    }

    // Get factory arrays for checking processing state
    let factory_arrays = segment.factory_arrays();

    // Count items in connection buffers
    let buffers = segment.connection_buffers();
    let mut input_buffer_items = 0u32;
    let mut output_buffer_items = 0u32;
    let mut router_buffer_items = 0u32;

    for buf_id in buffers.iter_ids() {
        if let Some(buf) = buffers.get(buf_id) {
            match buf {
                factory_core::logistics::ConnectionBuffer::InputItem(b) => {
                    input_buffer_items += b.buffered_item_count() as u32;
                }
                factory_core::logistics::ConnectionBuffer::OutputItem(b) => {
                    output_buffer_items += b.buffered_item_count() as u32;
                }
                factory_core::logistics::ConnectionBuffer::InputStack(b) => {
                    router_buffer_items += b.item_count() as u32;
                }
                factory_core::logistics::ConnectionBuffer::OutputStack(b) => {
                    router_buffer_items += b.item_count() as u32;
                }
            }
        }
    }

    // Count items being processed inside factories (mid-cycle)
    let mut processing_items = 0u32;
    for i in 0..6 {
        let fid = factory_types::FactoryId::new(i, 0);
        let remaining = factory_arrays.remaining_ticks_in_cycle(fid);
        let cycle = factory_arrays.ticks_per_cycle(fid);
        // If remaining < cycle, factory is mid-cycle (processing an item)
        if remaining < cycle && remaining > 0 {
            processing_items += 1;
        }
    }

    // Estimate production based on tick count
    // Source produces 1 item per 60 ticks
    let source_produced = tick / TICK_RATE;

    let elapsed_secs = tick as f64 / TICK_RATE as f64;

    // Count total items in system (belts + all buffers + processing)
    let total_items = belt_items
        + input_buffer_items
        + output_buffer_items
        + router_buffer_items
        + processing_items;

    println!(
        "t={:.1}s (tick {}): total={} (belts={}, buf={}, proc={}) | ~{} produced",
        elapsed_secs,
        tick,
        total_items,
        belt_items,
        input_buffer_items + output_buffer_items + router_buffer_items,
        processing_items,
        source_produced
    );
}
