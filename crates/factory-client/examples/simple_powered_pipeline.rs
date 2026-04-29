//! Simple Powered Pipeline Example
//!
//! Demonstrates a factory network with power requirements:
//! - Source → Splitter Router → 4 Powered Transformers → Merger Router → Sink
//! - Passive power generator providing energy to the transformers
//! - 32 Hz engine tick rate
//! - Configurable client refresh rate using RenderTick interpolation
//!
//! This example shows how to use the power node API through NetworkedClient.
//!
//! Run with: `cargo run --example simple_powered_pipeline`

use std::time::{Duration, Instant};

// Game clients only depend on factory-client. Access factory-core and factory-types
// through its re-exports.
use factory_client::factory_core::utils::builders::{Endpoint, FactoryBuilder, SegmentBuilder};
use factory_client::factory_types::{FactoryId, FactoryRef, PowerNetworkRef, SegmentId, WorldId};
use factory_client::{FactoryStatus, NetworkedClient};
use factory_host::ListenHost;

/// Simulation tick rate (Hz).
const TICK_RATE: u16 = 32;

/// Item types.
const ITEM_A: u16 = 1; // Raw material
const ITEM_B: u16 = 2; // Processed output

/// Power configuration.
const POWER_PER_TRANSFORMER: u64 = 50; // Joules per tick per transformer
const TOTAL_POWER_NEEDED: u64 = POWER_PER_TRANSFORMER * 4; // 200 J/tick total
const GENERATOR_OUTPUT: u64 = TOTAL_POWER_NEEDED; // Exactly match consumption

/// Number of factories in the pipeline (source + 4 transformers + sink).
const FACTORY_COUNT: u16 = 6;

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
///             Passive Generator (200 J/tick)
/// ```
fn main() {
    // Create the client — all setup goes through NetworkedClient
    let mut client = ListenHost::new();
    // ListenHost::new auto-allocates a single starting world at WorldId(0).
    let world = WorldId(0);

    // Create a power node and get its network
    let power_node_id = client.add_power_node(world);
    let power_network_id = client
        .network_for_node(power_node_id)
        .expect("power node should have network");

    // Add a passive generator to the network (200 J/tick = 4 transformers)
    let pg = client.add_passive_generator(world, GENERATOR_OUTPUT as u32);
    client
        .attach_passive_generator(pg, power_node_id)
        .expect("node should exist");

    // Build the segment with powered factories attached to the power node
    let segment = SegmentBuilder::new()
        // Factory 0: Source (produces 1 item A every 32 ticks = 1/sec)
        .factory(FactoryBuilder::source(ITEM_A, 1, TICK_RATE))
        // Factories 1-4: Powered Transformers (A→B, 240 ticks each = 0.25/sec throughput)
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
        // Factory 5: Sink (consumes 1 item B every 32 ticks = 1/sec)
        .factory(FactoryBuilder::sink(vec![(ITEM_B, 1)], TICK_RATE))
        // Router 0: Splitter (Source → 4 transformers, round-robin)
        .splitter(Endpoint::factory(0), 0, (1..=4).map(Endpoint::factory))
        // Router 1: Merger (4 transformers → Sink)
        .merger((1..=4).map(Endpoint::factory), 1, Endpoint::factory(5))
        .build();

    let segment_id = client.add_segment(world, segment).unwrap();

    // Timing configuration
    let tick_duration = Duration::from_secs_f64(1.0 / f64::from(TICK_RATE));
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
        "Power: Passive generator producing {} J/tick",
        GENERATOR_OUTPUT
    );
    println!();

    loop {
        let now = Instant::now();

        // Run simulation at 32 Hz
        while now >= next_tick {
            client.tick(vec![]);
            tick_count += 1;
            next_tick += tick_duration;
        }

        // Periodic stats output
        if now.duration_since(last_stats) >= stats_interval {
            print_stats(client.client(), segment_id, power_network_id, tick_count);
            last_stats = now;

            // Run for 10 seconds then exit
            if tick_count >= TICK_RATE as u64 * 10 {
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
fn print_stats(
    client: &NetworkedClient,
    segment_id: SegmentId,
    power_network_id: PowerNetworkRef,
    tick: u64,
) {
    // ListenHost wraps a standalone client which allocates WorldId(0).
    let world = WorldId(0);
    let w = client.world(world).unwrap();
    // Power satisfaction via client API (0-1024, where 1024 = 100%)
    let satisfaction = w.power_satisfaction(power_network_id);
    let satisfaction_pct = (satisfaction * 100) / factory_client::factory_core::power::POWER_SCALE;

    let factory_count = w.factory_count(segment_id).unwrap_or(0);
    let belt_count = w.belt_count(segment_id).unwrap_or(0);

    // Check factory states and power via client API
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

    let elapsed_secs = tick as f64 / f64::from(TICK_RATE);

    println!(
        "t={:.1}s (tick {}): factories={}, belts={} | in_cycle={}, waiting={} | power={}%",
        elapsed_secs, tick, factory_count, belt_count, in_cycle, waiting, satisfaction_pct
    );
}
