//! Simple Powered Pipeline Example
//!
//! Demonstrates a factory network with power requirements:
//! - Source → Splitter Router → 4 Powered Transformers → Merger Router → Sink
//! - Constant power generator providing energy to the transformers
//! - 60 Hz engine tick rate
//! - Configurable client refresh rate using RenderTick interpolation
//!
//! This example shows how to use the power node API through World/Client.
//!
//! Run with: `cargo run --example simple_powered_pipeline`

use std::time::{Duration, Instant};

use factory_client::ClientSubsystem;
use factory_core::utils::builders::{Endpoint, FactoryBuilder, SegmentBuilder};
use factory_core::world::segment::Segment;
use factory_types::{PowerNetworkId, PowerNodeId, SegmentId};

/// Simulation tick rate (Hz).
const TICK_RATE: u64 = 60;

/// Item types.
const ITEM_A: u16 = 1; // Raw material
const ITEM_B: u16 = 2; // Processed output

/// Power configuration.
const POWER_PER_TRANSFORMER: u64 = 50; // Joules per tick per transformer
const TOTAL_POWER_NEEDED: u64 = POWER_PER_TRANSFORMER * 4; // 200 J/tick total
const GENERATOR_OUTPUT: u64 = TOTAL_POWER_NEEDED; // Exactly match consumption

/// Builds the simple powered pipeline segment.
///
/// Layout:
/// ```text
///                    Source (1 A/sec)
///                         │
///                   Splitter Router
///                    ┌─┬─┬─┐
///                    │ │ │ │
///                    ▼ ▼ ▼ ▼
///            Powered Transformers 1-4 (A→B, need power)
///                    │ │ │ │
///                    └─┴─┴─┘
///                   Merger Router
///                         │
///                    Sink (1 B/sec)
///
///              Power Network
///                    │
///             Constant Generator (200 J/tick)
/// ```
fn build_segment(power_node_id: PowerNodeId) -> Segment {
    SegmentBuilder::new()
        // Factory 0: Source (produces 1 item A every 60 ticks = 1/sec)
        .factory(FactoryBuilder::source(ITEM_A, 1, TICK_RATE))
        // Factories 1-4: Powered Transformers (A→B, 240 ticks each = 0.25/sec throughput)
        // Each requires 50 J/tick from the power network
        .factory(
            FactoryBuilder::processor(vec![(ITEM_A, 1)], vec![(ITEM_B, 1)], TICK_RATE * 4)
                .with_power_consumer(power_node_id, POWER_PER_TRANSFORMER),
        )
        .factory(
            FactoryBuilder::processor(vec![(ITEM_A, 1)], vec![(ITEM_B, 1)], TICK_RATE * 4)
                .with_power_consumer(power_node_id, POWER_PER_TRANSFORMER),
        )
        .factory(
            FactoryBuilder::processor(vec![(ITEM_A, 1)], vec![(ITEM_B, 1)], TICK_RATE * 4)
                .with_power_consumer(power_node_id, POWER_PER_TRANSFORMER),
        )
        .factory(
            FactoryBuilder::processor(vec![(ITEM_A, 1)], vec![(ITEM_B, 1)], TICK_RATE * 4)
                .with_power_consumer(power_node_id, POWER_PER_TRANSFORMER),
        )
        // Factory 5: Sink (consumes 1 item B every 60 ticks = 1/sec)
        .factory(FactoryBuilder::sink(vec![(ITEM_B, 1)], TICK_RATE))
        // Router 0: Splitter (Source → 4 transformers, round-robin)
        .splitter(Endpoint::factory(0), 0, (1..=4).map(Endpoint::factory))
        // Router 1: Merger (4 transformers → Sink)
        .merger((1..=4).map(Endpoint::factory), 1, Endpoint::factory(5))
        .build()
}

fn main() {
    // Create the client
    let mut client = ClientSubsystem::new_offline();

    // Create a power node and get its network
    // The power node creates its own network automatically
    let power_node_id = client.world_mut().add_power_node();
    let power_network_id = client
        .world()
        .network_for_node(power_node_id)
        .expect("power node should have network");

    // Add a constant generator to the network
    // This generator produces 200 J/tick, matching the total consumption of 4 transformers
    client
        .world_mut()
        .add_constant_generator(power_network_id, GENERATOR_OUTPUT)
        .expect("network should exist");

    // Build the segment with powered factories attached to the power node
    let segment = build_segment(power_node_id);
    let segment_id = SegmentId::new(0, 0);

    client.add_segment(segment_id, segment).unwrap();

    // Timing configuration
    let tick_duration = Duration::from_secs_f64(1.0 / TICK_RATE as f64);
    let stats_interval = Duration::from_secs(1);

    let start = Instant::now();
    let mut next_tick = start;
    let mut last_stats = start;
    let mut tick_count: u64 = 0;

    println!("Simple Powered Pipeline Example");
    println!("================================");
    println!("Tick rate: {} Hz", TICK_RATE);
    println!("Source: 1 item A per second");
    println!(
        "Transformers: 4x powered A→B (0.25 items/sec each, {} J/tick each)",
        POWER_PER_TRANSFORMER
    );
    println!("Sink: 1 item B per second");
    println!(
        "Power: Constant generator producing {} J/tick",
        GENERATOR_OUTPUT
    );
    println!();

    loop {
        let now = Instant::now();

        // Run simulation at 60 Hz
        while now >= next_tick {
            client.tick();
            tick_count += 1;
            next_tick += tick_duration;
        }

        // Periodic stats output
        if now.duration_since(last_stats) >= stats_interval {
            print_stats(&client, segment_id, power_network_id, tick_count);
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
fn print_stats(
    client: &ClientSubsystem,
    segment_id: SegmentId,
    power_network_id: PowerNetworkId,
    tick: u64,
) {
    let segment_arc = client.world().segment(segment_id).unwrap();
    let segment = segment_arc.lock().unwrap();

    // Power statistics
    let satisfaction = client.world().power_satisfaction(power_network_id);
    let satisfaction_pct = (satisfaction * 100) / factory_core::power::POWER_SCALE;

    // Count items on belts
    let belt_items: u32 = segment.belts().iter().map(|b| b.item_count() as u32).sum();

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
    let factory_arrays = segment.factory_arrays();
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

    let elapsed_secs = tick as f64 / TICK_RATE as f64;
    let total_items = belt_items
        + input_buffer_items
        + output_buffer_items
        + router_buffer_items
        + processing_items;

    println!(
        "t={:.1}s (tick {}): items={} (belts={}, buf={}, proc={}) | power={}%",
        elapsed_secs,
        tick,
        total_items,
        belt_items,
        input_buffer_items + output_buffer_items + router_buffer_items,
        processing_items,
        satisfaction_pct
    );
}
