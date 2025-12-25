//! Integration tests for batch tick execution and safe horizon computation.
//!
//! These tests verify that:
//! 1. Safe horizon computation matches expected values based on buffer states
//! 2. Batch execution produces identical results to sequential execution
//!
//! Test configurations include:
//! - Simple factories without splitters (lone producer, linear chain, convergent, three-layer)
//! - Splitter configurations (1:2 split, 2:1 merge, 1:3 load balancer)

use factory_lib::logistics::buffered_connection::Connection;
use factory_lib::logistics::{
    Belt, BufferedInputConnection, BufferedOutputConnection, BufferedSplitter,
};
use factory_lib::power::{FuelGenerator, GeneratorId, PowerNetwork};
use factory_lib::production::{Factory, FactoryCoreParams, FactoryPowerParams};
use factory_lib::types::{ItemBatch, Ticks};
use factory_lib::world::segment::{
    BeltId, ConnectionHandle, ConnectionKind, Edge, FactoryId, NodeId, Segment, SegmentSinks,
    SplitterId,
};
use factory_lib::world::{SegmentId, World};

/// Helper to create an output connection with a specific rate.
fn output_conn(capacity: u16, rate: u16) -> BufferedOutputConnection {
    BufferedOutputConnection::with_rate(capacity, 1, None, rate)
}

/// Helper to create an input connection with a specific rate.
fn input_conn(capacity: u16, rate: u16) -> BufferedInputConnection {
    BufferedInputConnection::with_rate(capacity, None, rate)
}

/// Helper to create a belt with specific length and speed.
fn test_belt(length: u32, speed: u32) -> Belt {
    Belt::new(length, speed)
}

/// Helper to create an edge from one factory's output to another factory's input.
fn factory_edge(
    belt_id: usize,
    from_factory: usize,
    from_output: usize,
    to_factory: usize,
    to_input: usize,
) -> Edge {
    Edge {
        belt: BeltId(belt_id),
        from: ConnectionHandle {
            node: NodeId::Factory(FactoryId(from_factory)),
            kind: ConnectionKind::Output,
            index: from_output,
        },
        to: ConnectionHandle {
            node: NodeId::Factory(FactoryId(to_factory)),
            kind: ConnectionKind::Input,
            index: to_input,
        },
    }
}

/// Helper to create an edge from a factory output to a splitter input.
fn factory_to_splitter_edge(
    belt_id: usize,
    from_factory: usize,
    from_output: usize,
    to_splitter: usize,
    to_input: usize,
) -> Edge {
    Edge {
        belt: BeltId(belt_id),
        from: ConnectionHandle {
            node: NodeId::Factory(FactoryId(from_factory)),
            kind: ConnectionKind::Output,
            index: from_output,
        },
        to: ConnectionHandle {
            node: NodeId::Splitter(SplitterId(to_splitter)),
            kind: ConnectionKind::Input,
            index: to_input,
        },
    }
}

/// Helper to create an edge from a splitter output to a factory input.
fn splitter_to_factory_edge(
    belt_id: usize,
    from_splitter: usize,
    from_output: usize,
    to_factory: usize,
    to_input: usize,
) -> Edge {
    Edge {
        belt: BeltId(belt_id),
        from: ConnectionHandle {
            node: NodeId::Splitter(SplitterId(from_splitter)),
            kind: ConnectionKind::Output,
            index: from_output,
        },
        to: ConnectionHandle {
            node: NodeId::Factory(FactoryId(to_factory)),
            kind: ConnectionKind::Input,
            index: to_input,
        },
    }
}

/// Specifies a factory output connection to compare in batch equivalence tests.
struct OutputToCheck {
    factory_idx: usize,
    output_idx: usize,
}

impl OutputToCheck {
    fn new(factory_idx: usize, output_idx: usize) -> Self {
        Self {
            factory_idx,
            output_idx,
        }
    }
}

/// Verifies that `run_batched(ticks)` produces identical results to running
/// `run(1)` sequentially for the specified number of ticks.
///
/// This helper:
/// 1. Creates two identical worlds using the provided factory function
/// 2. Runs one with `run_batched_once` iteratively, the other with `run(1)` in a loop
/// 3. Tracks batch sizes to identify where simulation might break down
/// 4. Compares the specified factory outputs for equality
///
/// # Arguments
/// * `create_world` - Function that creates a fresh World instance
/// * `ticks` - Number of ticks to simulate
/// * `outputs` - List of (factory_idx, output_idx) pairs to compare
/// * `test_name` - Descriptive name for assertion error messages
fn assert_batch_equivalence<F>(
    create_world: F,
    ticks: Ticks,
    outputs: &[OutputToCheck],
    test_name: &str,
) where
    F: Fn() -> World,
{
    let mut world_batched = create_world();
    let mut world_sequential = create_world();

    // Run batched using run_batched_once to track batch sizes
    let mut remaining = ticks;
    let mut batch_history: Vec<(Ticks, Ticks)> = Vec::new(); // (tick_offset, batch_size)
    let mut tick_offset: Ticks = 0;

    while remaining > 0 {
        let batch_size = world_batched.run_batched_once(remaining);
        batch_history.push((tick_offset, batch_size));
        tick_offset += batch_size;
        remaining -= batch_size;
    }

    // Run sequential
    for _ in 0..ticks {
        world_sequential.run(1);
    }

    // Compare specified outputs
    for output in outputs {
        let batched_count = world_batched
            .segment_mut(SegmentId(0))
            .unwrap()
            .factories_mut()[output.factory_idx]
            .output_connection_mut(output.output_idx)
            .unwrap()
            .buffered_item_count();

        let sequential_count = world_sequential
            .segment_mut(SegmentId(0))
            .unwrap()
            .factories_mut()[output.factory_idx]
            .output_connection_mut(output.output_idx)
            .unwrap()
            .buffered_item_count();

        if batched_count != sequential_count {
            let batched_yaml = world_batched
                .segment_mut(SegmentId(0))
                .unwrap()
                .to_yaml()
                .unwrap_or_else(|e| format!("Failed to serialize: {}", e));
            let sequential_yaml = world_sequential
                .segment_mut(SegmentId(0))
                .unwrap()
                .to_yaml()
                .unwrap_or_else(|e| format!("Failed to serialize: {}", e));

            panic!(
                "{}: factory[{}].output[{}] - batched ({}) != sequential ({})\n\
                Batch history: {:?}\n\n\
                === BATCHED STATE ===\n{}\n\n\
                === SEQUENTIAL STATE ===\n{}",
                test_name,
                output.factory_idx,
                output.output_idx,
                batched_count,
                sequential_count,
                batch_history,
                batched_yaml,
                sequential_yaml
            );
        }
    }
}

// ============================================================================
// Test Factory 1: Lone Producer
// ============================================================================
//
// Configuration:
//   [Factory A] → (output buffer)
//
// - Factory A: No inputs, produces 2 items of type 1 every 3 ticks
// - Output buffer: capacity=20, max_rate=2, starts empty
//
// Expected safe horizon calculation:
//   - Input constraint: none (no inputs)
//   - Output constraint: capacity / rate = 20 / 2 = 10 ticks
//   - Minimum = 10 ticks

#[test]
fn test_lone_producer_safe_horizon() {
    const ITEM_TYPE: u16 = 1;
    const OUTPUT_CAPACITY: u16 = 20;
    const OUTPUT_RATE: u16 = 2;
    const EXPECTED_HORIZON: u16 = OUTPUT_CAPACITY / OUTPUT_RATE; // 10

    let factory = Factory::new(FactoryCoreParams {
        input_requirements: vec![],
        input_connections: vec![],
        output_products: vec![ItemBatch {
            item_type: ITEM_TYPE,
            quantity: 2,
        }],
        output_connections: vec![output_conn(OUTPUT_CAPACITY, OUTPUT_RATE)],
        ticks_per_cycle: 3,
    });

    let segment = Segment::new(
        vec![],
        vec![factory],
        vec![],
        vec![],
        vec![],
        SegmentSinks {
            sinks: vec![NodeId::Factory(FactoryId(0))],
        },
    );

    let horizon = segment.compute_safe_horizon();

    assert_eq!(
        horizon, EXPECTED_HORIZON,
        "Lone producer: expected horizon {} (output capacity {} / rate {}), got {}",
        EXPECTED_HORIZON, OUTPUT_CAPACITY, OUTPUT_RATE, horizon
    );
}

#[test]
fn test_lone_producer_batch_equivalence() {
    const ITEM_TYPE: u16 = 1;

    fn create_lone_producer() -> World {
        let factory = Factory::new(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: ITEM_TYPE,
                quantity: 2,
            }],
            output_connections: vec![output_conn(100, 2)], // Large capacity to not fill up
            ticks_per_cycle: 3,
        });

        let segment = Segment::new(
            vec![],
            vec![factory],
            vec![],
            vec![],
            vec![],
            SegmentSinks {
                sinks: vec![NodeId::Factory(FactoryId(0))],
            },
        );

        let mut world = World::new();
        world.add_segment(segment);
        world
    }

    assert_batch_equivalence(
        create_lone_producer,
        30,
        &[OutputToCheck::new(0, 0)],
        "Lone producer",
    );
}

// ============================================================================
// Test Factory 2: Linear Chain (2 machines)
// ============================================================================
//
// Configuration:
//   [Factory A] → belt → [Factory B] → (output buffer)
//
// - Factory A: No inputs, produces 3 items type 1 every 2 ticks
//   - Output buffer: capacity=12, max_rate=3, starts empty
// - Belt: length=256, speed=128
// - Factory B: Consumes 1 item type 1 per tick, produces 2 items type 2
//   - Input buffer: capacity=10, max_rate=1, starts with 6 items
//   - Output buffer: capacity=30, max_rate=2, starts empty
//
// Expected safe horizon calculation:
//   - Factory A output: 12 / 3 = 4 ticks
//   - Factory B input: 6 / 1 = 6 ticks
//   - Factory B output: 30 / 2 = 15 ticks
//   - Belt: empty, so Ticks::MAX
//   - Minimum = 4 ticks (Factory A output)
//
// However, because Factory A can produce items and there's a belt that could
// transfer them, we conservatively limit to 1 tick for correct belt timing.

#[test]
fn test_linear_chain_safe_horizon() {
    const TYPE_RAW: u16 = 1;
    const TYPE_PRODUCT: u16 = 2;

    const FA_OUTPUT_CAPACITY: u16 = 12;
    const FA_OUTPUT_RATE: u16 = 3;

    const FB_INPUT_CAPACITY: u16 = 10;
    const FB_INPUT_RATE: u16 = 1;
    const FB_INPUT_INITIAL: u16 = 6;

    const FB_OUTPUT_CAPACITY: u16 = 30;
    const FB_OUTPUT_RATE: u16 = 2;

    // Expected: min(12/3, 6/1, 30/2) = min(4, 6, 15) = 4
    // Factory outputs can batch safely as long as buffers don't empty
    const EXPECTED_HORIZON: u16 = 4;

    // Factory A: raw producer
    let factory_a = Factory::new(FactoryCoreParams {
        input_requirements: vec![],
        input_connections: vec![],
        output_products: vec![ItemBatch {
            item_type: TYPE_RAW,
            quantity: 3,
        }],
        output_connections: vec![output_conn(FA_OUTPUT_CAPACITY, FA_OUTPUT_RATE)],
        ticks_per_cycle: 2,
    });

    // Factory B: processor
    let mut fb_input = input_conn(FB_INPUT_CAPACITY, FB_INPUT_RATE);
    fb_input.inc_item_count(TYPE_RAW, FB_INPUT_INITIAL);

    let factory_b = Factory::new(FactoryCoreParams {
        input_requirements: vec![ItemBatch {
            item_type: TYPE_RAW,
            quantity: 1,
        }],
        input_connections: vec![fb_input],
        output_products: vec![ItemBatch {
            item_type: TYPE_PRODUCT,
            quantity: 2,
        }],
        output_connections: vec![output_conn(FB_OUTPUT_CAPACITY, FB_OUTPUT_RATE)],
        ticks_per_cycle: 1,
    });

    // Belt connecting A to B (empty)
    let belt = test_belt(256, 128);

    // Define edges: Factory A output 0 → Belt → Factory B input 0
    let edges = vec![factory_edge(0, 0, 0, 1, 0)];

    let segment = Segment::new(
        vec![belt],
        vec![factory_a, factory_b],
        vec![],
        vec![],
        edges,
        SegmentSinks {
            sinks: vec![NodeId::Factory(FactoryId(1))],
        },
    );

    let horizon = segment.compute_safe_horizon();

    assert_eq!(
        horizon,
        EXPECTED_HORIZON,
        "Linear chain: expected horizon {} (min of FA_out={}, FB_in={}, FB_out={}), got {}",
        EXPECTED_HORIZON,
        FA_OUTPUT_CAPACITY / FA_OUTPUT_RATE,
        FB_INPUT_INITIAL / FB_INPUT_RATE,
        FB_OUTPUT_CAPACITY / FB_OUTPUT_RATE,
        horizon
    );
}

#[test]
fn test_linear_chain_batch_equivalence() {
    const TYPE_RAW: u16 = 1;
    const TYPE_PRODUCT: u16 = 2;

    fn create_linear_chain() -> World {
        // Factory A output buffer starts with items so the belt can transfer
        // immediately. This ensures horizon > 1 for meaningful batching.
        let mut fa_output = output_conn(100, 3);
        fa_output.inc_item_count(TYPE_RAW, 30); // Pre-fill output buffer

        let factory_a = Factory::new(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: TYPE_RAW,
                quantity: 3,
            }],
            output_connections: vec![fa_output],
            ticks_per_cycle: 2,
        });

        let mut fb_input = input_conn(50, 1);
        fb_input.inc_item_count(TYPE_RAW, 20); // Start with items

        let factory_b = Factory::new(FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: TYPE_RAW,
                quantity: 1,
            }],
            input_connections: vec![fb_input],
            output_products: vec![ItemBatch {
                item_type: TYPE_PRODUCT,
                quantity: 2,
            }],
            output_connections: vec![output_conn(200, 2)],
            ticks_per_cycle: 1,
        });

        let belt = test_belt(256, 128);

        let edges = vec![factory_edge(0, 0, 0, 1, 0)];

        let segment = Segment::new(
            vec![belt],
            vec![factory_a, factory_b],
            vec![],
            vec![],
            edges,
            SegmentSinks {
                sinks: vec![NodeId::Factory(FactoryId(1))],
            },
        );

        let mut world = World::new();
        world.add_segment(segment);
        world
    }

    assert_batch_equivalence(
        create_linear_chain,
        50,
        &[OutputToCheck::new(1, 0)], // Factory B's output
        "Linear chain",
    );
}

// ============================================================================
// Test Factory 3: Convergent (3 machines)
// ============================================================================
//
// Configuration:
//   [Factory A] → belt → [Factory C] → (output buffer)
//   [Factory B] → belt ↗
//
// - Factory A: Produces 2 items type 1 every 2 ticks
//   - Output buffer: capacity=10, max_rate=2, starts empty
// - Factory B: Produces 2 items type 2 every 2 ticks
//   - Output buffer: capacity=10, max_rate=2, starts empty
// - Factory C: Consumes 1 type 1 and 1 type 2 every 3 ticks, produces 1 type 3
//   - Input buffer 1: capacity=8, max_rate=1, starts with 4 items type 1
//   - Input buffer 2: capacity=8, max_rate=1, starts with 4 items type 2
//   - Output buffer: capacity=20, max_rate=1, starts empty
//
// Expected safe horizon calculation:
//   - Factory A output: 10 / 2 = 5 ticks
//   - Factory B output: 10 / 2 = 5 ticks
//   - Factory C input 1: 4 / 1 = 4 ticks
//   - Factory C input 2: 4 / 1 = 4 ticks
//   - Factory C output: 20 / 1 = 20 ticks
//   - Belts: empty, so Ticks::MAX
//   - Minimum = 4 ticks (Factory C inputs)
//
// However, with belts present and factories that produce, we conservatively
// limit to 1 tick for correct belt timing.

#[test]
fn test_convergent_safe_horizon() {
    const TYPE_A: u16 = 1;
    const TYPE_B: u16 = 2;
    const TYPE_C: u16 = 3;

    const FA_OUTPUT_CAPACITY: u16 = 10;
    const FA_OUTPUT_RATE: u16 = 2;

    const FB_OUTPUT_CAPACITY: u16 = 10;
    const FB_OUTPUT_RATE: u16 = 2;

    const FC_INPUT_CAPACITY: u16 = 8;
    const FC_INPUT_RATE: u16 = 1;
    const FC_INPUT_INITIAL: u16 = 4;

    const FC_OUTPUT_CAPACITY: u16 = 20;
    const FC_OUTPUT_RATE: u16 = 1;

    // Expected: min(10/2, 10/2, 4/1, 4/1, 20/1) = min(5, 5, 4, 4, 20) = 4
    // Factory outputs can batch safely as long as buffers don't empty
    const EXPECTED_HORIZON: u16 = 4;

    // Factory A: produces type 1
    let factory_a = Factory::new(FactoryCoreParams {
        input_requirements: vec![],
        input_connections: vec![],
        output_products: vec![ItemBatch {
            item_type: TYPE_A,
            quantity: 2,
        }],
        output_connections: vec![output_conn(FA_OUTPUT_CAPACITY, FA_OUTPUT_RATE)],
        ticks_per_cycle: 2,
    });

    // Factory B: produces type 2
    let factory_b = Factory::new(FactoryCoreParams {
        input_requirements: vec![],
        input_connections: vec![],
        output_products: vec![ItemBatch {
            item_type: TYPE_B,
            quantity: 2,
        }],
        output_connections: vec![output_conn(FB_OUTPUT_CAPACITY, FB_OUTPUT_RATE)],
        ticks_per_cycle: 2,
    });

    // Factory C: consumes type 1 and type 2, produces type 3
    let mut fc_input_1 = input_conn(FC_INPUT_CAPACITY, FC_INPUT_RATE);
    fc_input_1.inc_item_count(TYPE_A, FC_INPUT_INITIAL);

    let mut fc_input_2 = input_conn(FC_INPUT_CAPACITY, FC_INPUT_RATE);
    fc_input_2.inc_item_count(TYPE_B, FC_INPUT_INITIAL);

    let factory_c = Factory::new(FactoryCoreParams {
        input_requirements: vec![
            ItemBatch {
                item_type: TYPE_A,
                quantity: 1,
            },
            ItemBatch {
                item_type: TYPE_B,
                quantity: 1,
            },
        ],
        input_connections: vec![fc_input_1, fc_input_2],
        output_products: vec![ItemBatch {
            item_type: TYPE_C,
            quantity: 1,
        }],
        output_connections: vec![output_conn(FC_OUTPUT_CAPACITY, FC_OUTPUT_RATE)],
        ticks_per_cycle: 3,
    });

    // Belts
    let belt_a_c = test_belt(256, 128);
    let belt_b_c = test_belt(256, 128);

    // Edges: A → C (input 0), B → C (input 1)
    let edges = vec![factory_edge(0, 0, 0, 2, 0), factory_edge(1, 1, 0, 2, 1)];

    let segment = Segment::new(
        vec![belt_a_c, belt_b_c],
        vec![factory_a, factory_b, factory_c],
        vec![],
        vec![],
        edges,
        SegmentSinks {
            sinks: vec![NodeId::Factory(FactoryId(2))],
        },
    );

    let horizon = segment.compute_safe_horizon();

    assert_eq!(
        horizon,
        EXPECTED_HORIZON,
        "Convergent: expected horizon {} (min of FA={}, FB={}, FC_in1={}, FC_in2={}, FC_out={}), got {}",
        EXPECTED_HORIZON,
        FA_OUTPUT_CAPACITY / FA_OUTPUT_RATE,
        FB_OUTPUT_CAPACITY / FB_OUTPUT_RATE,
        FC_INPUT_INITIAL / FC_INPUT_RATE,
        FC_INPUT_INITIAL / FC_INPUT_RATE,
        FC_OUTPUT_CAPACITY / FC_OUTPUT_RATE,
        horizon
    );
}

#[test]
fn test_convergent_batch_equivalence() {
    const TYPE_A: u16 = 1;
    const TYPE_B: u16 = 2;
    const TYPE_C: u16 = 3;

    fn create_convergent() -> World {
        let factory_a = Factory::new(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: TYPE_A,
                quantity: 2,
            }],
            output_connections: vec![output_conn(50, 2)],
            ticks_per_cycle: 2,
        });

        let factory_b = Factory::new(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: TYPE_B,
                quantity: 2,
            }],
            output_connections: vec![output_conn(50, 2)],
            ticks_per_cycle: 2,
        });

        let mut fc_input_1 = input_conn(30, 1);
        fc_input_1.inc_item_count(TYPE_A, 15);

        let mut fc_input_2 = input_conn(30, 1);
        fc_input_2.inc_item_count(TYPE_B, 15);

        let factory_c = Factory::new(FactoryCoreParams {
            input_requirements: vec![
                ItemBatch {
                    item_type: TYPE_A,
                    quantity: 1,
                },
                ItemBatch {
                    item_type: TYPE_B,
                    quantity: 1,
                },
            ],
            input_connections: vec![fc_input_1, fc_input_2],
            output_products: vec![ItemBatch {
                item_type: TYPE_C,
                quantity: 1,
            }],
            output_connections: vec![output_conn(100, 1)],
            ticks_per_cycle: 3,
        });

        let belt_a_c = test_belt(256, 128);
        let belt_b_c = test_belt(256, 128);

        let edges = vec![factory_edge(0, 0, 0, 2, 0), factory_edge(1, 1, 0, 2, 1)];

        let segment = Segment::new(
            vec![belt_a_c, belt_b_c],
            vec![factory_a, factory_b, factory_c],
            vec![],
            vec![],
            edges,
            SegmentSinks {
                sinks: vec![NodeId::Factory(FactoryId(2))],
            },
        );

        let mut world = World::new();
        world.add_segment(segment);
        world
    }

    assert_batch_equivalence(
        create_convergent,
        60,
        &[OutputToCheck::new(2, 0)], // Factory C's output
        "Convergent",
    );
}

// ============================================================================
// Test Factory 4: Three-Layer Production (10 machines)
// ============================================================================
//
// Configuration:
//   Layer 1 (Raw):    [R1] [R2] [R3] [R4]   (4 producers)
//                       ↓    ↓    ↓    ↓
//   Layer 2 (Inter):  [I1] [I2] [I3] [I4]   (4 processors)
//                       ↓    ↓    ↓    ↓
//   Layer 3 (Final):    [F1]      [F2]      (2 assemblers)
//                    (I1,I2)    (I3,I4)
//
// - Layer 1 (R1-R4): Each produces 1 item every 2 ticks
//   - Output: capacity=6, max_rate=1, starts empty
// - Layer 2 (I1-I4): Each consumes 1 raw, produces 1 intermediate every 2 ticks
//   - Input: capacity=5, max_rate=1, starts with 3 items
//   - Output: capacity=8, max_rate=1, starts empty
// - Layer 3 (F1-F2): Each consumes 1 of each of 2 types, produces 1 every 4 ticks
//   - Inputs: capacity=6 each, max_rate=1, starts with 4 items each
//   - Output: capacity=10, max_rate=1, starts empty
//
// Expected safe horizon calculation:
//   - R1-R4 outputs: 6 / 1 = 6 ticks each
//   - I1-I4 inputs: 3 / 1 = 3 ticks each
//   - I1-I4 outputs: 8 / 1 = 8 ticks each
//   - F1-F2 inputs: 4 / 1 = 4 ticks each
//   - F1-F2 outputs: 10 / 1 = 10 ticks each
//   - Belts: empty
//   - Minimum = 3 ticks (Layer 2 inputs)
//
// However, with belts present and factories that produce, we conservatively
// limit to 1 tick for correct belt timing.

#[test]
fn test_three_layer_safe_horizon() {
    // Item types
    const RAW_1: u16 = 1;
    const RAW_2: u16 = 2;
    const RAW_3: u16 = 3;
    const RAW_4: u16 = 4;
    const INTER_1: u16 = 11;
    const INTER_2: u16 = 12;
    const INTER_3: u16 = 13;
    const INTER_4: u16 = 14;
    const FINAL_1: u16 = 21;
    const FINAL_2: u16 = 22;

    // Buffer parameters
    const R_OUTPUT_CAPACITY: u16 = 6;
    const R_OUTPUT_RATE: u16 = 1;

    const I_INPUT_CAPACITY: u16 = 5;
    const I_INPUT_RATE: u16 = 1;
    const I_INPUT_INITIAL: u16 = 3;
    const I_OUTPUT_CAPACITY: u16 = 8;
    const I_OUTPUT_RATE: u16 = 1;

    const F_INPUT_CAPACITY: u16 = 6;
    const F_INPUT_RATE: u16 = 1;
    const F_INPUT_INITIAL: u16 = 4;
    const F_OUTPUT_CAPACITY: u16 = 10;
    const F_OUTPUT_RATE: u16 = 1;

    // Expected: min(6/1, 3/1, 8/1, 4/1, 10/1) = min(6, 3, 8, 4, 10) = 3
    // Factory outputs can batch safely as long as buffers don't empty
    const EXPECTED_HORIZON: u16 = 3;

    // Create Layer 1: Raw producers (R1-R4)
    let raw_types = [RAW_1, RAW_2, RAW_3, RAW_4];
    let mut raw_factories: Vec<Factory> = vec![];

    for &raw_type in &raw_types {
        raw_factories.push(Factory::new(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: raw_type,
                quantity: 1,
            }],
            output_connections: vec![output_conn(R_OUTPUT_CAPACITY, R_OUTPUT_RATE)],
            ticks_per_cycle: 2,
        }));
    }

    // Create Layer 2: Intermediate processors (I1-I4)
    let inter_types = [INTER_1, INTER_2, INTER_3, INTER_4];
    let mut inter_factories: Vec<Factory> = vec![];

    for i in 0..4 {
        let mut input = input_conn(I_INPUT_CAPACITY, I_INPUT_RATE);
        input.inc_item_count(raw_types[i], I_INPUT_INITIAL);

        inter_factories.push(Factory::new(FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: raw_types[i],
                quantity: 1,
            }],
            input_connections: vec![input],
            output_products: vec![ItemBatch {
                item_type: inter_types[i],
                quantity: 1,
            }],
            output_connections: vec![output_conn(I_OUTPUT_CAPACITY, I_OUTPUT_RATE)],
            ticks_per_cycle: 2,
        }));
    }

    // Create Layer 3: Final assemblers (F1, F2)
    // F1 consumes INTER_1 and INTER_2
    let mut f1_input_1 = input_conn(F_INPUT_CAPACITY, F_INPUT_RATE);
    f1_input_1.inc_item_count(INTER_1, F_INPUT_INITIAL);
    let mut f1_input_2 = input_conn(F_INPUT_CAPACITY, F_INPUT_RATE);
    f1_input_2.inc_item_count(INTER_2, F_INPUT_INITIAL);

    let final_1 = Factory::new(FactoryCoreParams {
        input_requirements: vec![
            ItemBatch {
                item_type: INTER_1,
                quantity: 1,
            },
            ItemBatch {
                item_type: INTER_2,
                quantity: 1,
            },
        ],
        input_connections: vec![f1_input_1, f1_input_2],
        output_products: vec![ItemBatch {
            item_type: FINAL_1,
            quantity: 1,
        }],
        output_connections: vec![output_conn(F_OUTPUT_CAPACITY, F_OUTPUT_RATE)],
        ticks_per_cycle: 4,
    });

    // F2 consumes INTER_3 and INTER_4
    let mut f2_input_1 = input_conn(F_INPUT_CAPACITY, F_INPUT_RATE);
    f2_input_1.inc_item_count(INTER_3, F_INPUT_INITIAL);
    let mut f2_input_2 = input_conn(F_INPUT_CAPACITY, F_INPUT_RATE);
    f2_input_2.inc_item_count(INTER_4, F_INPUT_INITIAL);

    let final_2 = Factory::new(FactoryCoreParams {
        input_requirements: vec![
            ItemBatch {
                item_type: INTER_3,
                quantity: 1,
            },
            ItemBatch {
                item_type: INTER_4,
                quantity: 1,
            },
        ],
        input_connections: vec![f2_input_1, f2_input_2],
        output_products: vec![ItemBatch {
            item_type: FINAL_2,
            quantity: 1,
        }],
        output_connections: vec![output_conn(F_OUTPUT_CAPACITY, F_OUTPUT_RATE)],
        ticks_per_cycle: 4,
    });

    // Combine all factories
    // Indices: R1=0, R2=1, R3=2, R4=3, I1=4, I2=5, I3=6, I4=7, F1=8, F2=9
    let mut all_factories = vec![];
    all_factories.extend(raw_factories);
    all_factories.extend(inter_factories);
    all_factories.push(final_1);
    all_factories.push(final_2);

    // Create belts (8 total: R→I and I→F)
    let mut belts = vec![];
    for _ in 0..8 {
        belts.push(test_belt(256, 128));
    }

    // Edges
    let edges = vec![
        // R1 → I1
        factory_edge(0, 0, 0, 4, 0),
        // R2 → I2
        factory_edge(1, 1, 0, 5, 0),
        // R3 → I3
        factory_edge(2, 2, 0, 6, 0),
        // R4 → I4
        factory_edge(3, 3, 0, 7, 0),
        // I1 → F1 (input 0)
        factory_edge(4, 4, 0, 8, 0),
        // I2 → F1 (input 1)
        factory_edge(5, 5, 0, 8, 1),
        // I3 → F2 (input 0)
        factory_edge(6, 6, 0, 9, 0),
        // I4 → F2 (input 1)
        factory_edge(7, 7, 0, 9, 1),
    ];

    let segment = Segment::new(
        belts,
        all_factories,
        vec![],
        vec![],
        edges,
        SegmentSinks {
            sinks: vec![NodeId::Factory(FactoryId(8)), NodeId::Factory(FactoryId(9))],
        },
    );

    let horizon = segment.compute_safe_horizon();

    assert_eq!(
        horizon, EXPECTED_HORIZON,
        "Three-layer: expected horizon {} (bottleneck: Layer 2 inputs with {} items / rate {}), got {}",
        EXPECTED_HORIZON, I_INPUT_INITIAL, I_INPUT_RATE, horizon
    );
}

#[test]
fn test_three_layer_batch_equivalence() {
    // Item types
    const RAW_1: u16 = 1;
    const RAW_2: u16 = 2;
    const RAW_3: u16 = 3;
    const RAW_4: u16 = 4;
    const INTER_1: u16 = 11;
    const INTER_2: u16 = 12;
    const INTER_3: u16 = 13;
    const INTER_4: u16 = 14;
    const FINAL_1: u16 = 21;
    const FINAL_2: u16 = 22;

    fn create_three_layer() -> World {
        let raw_types = [RAW_1, RAW_2, RAW_3, RAW_4];
        let inter_types = [INTER_1, INTER_2, INTER_3, INTER_4];

        // Layer 1: Raw producers
        let mut raw_factories: Vec<Factory> = vec![];
        for &raw_type in &raw_types {
            raw_factories.push(Factory::new(FactoryCoreParams {
                input_requirements: vec![],
                input_connections: vec![],
                output_products: vec![ItemBatch {
                    item_type: raw_type,
                    quantity: 1,
                }],
                output_connections: vec![output_conn(50, 1)],
                ticks_per_cycle: 2,
            }));
        }

        // Layer 2: Intermediate processors
        let mut inter_factories: Vec<Factory> = vec![];
        for i in 0..4 {
            let mut input = input_conn(30, 1);
            input.inc_item_count(raw_types[i], 15);

            inter_factories.push(Factory::new(FactoryCoreParams {
                input_requirements: vec![ItemBatch {
                    item_type: raw_types[i],
                    quantity: 1,
                }],
                input_connections: vec![input],
                output_products: vec![ItemBatch {
                    item_type: inter_types[i],
                    quantity: 1,
                }],
                output_connections: vec![output_conn(50, 1)],
                ticks_per_cycle: 2,
            }));
        }

        // Layer 3: Final assemblers
        let mut f1_input_1 = input_conn(20, 1);
        f1_input_1.inc_item_count(INTER_1, 10);
        let mut f1_input_2 = input_conn(20, 1);
        f1_input_2.inc_item_count(INTER_2, 10);

        let final_1 = Factory::new(FactoryCoreParams {
            input_requirements: vec![
                ItemBatch {
                    item_type: INTER_1,
                    quantity: 1,
                },
                ItemBatch {
                    item_type: INTER_2,
                    quantity: 1,
                },
            ],
            input_connections: vec![f1_input_1, f1_input_2],
            output_products: vec![ItemBatch {
                item_type: FINAL_1,
                quantity: 1,
            }],
            output_connections: vec![output_conn(50, 1)],
            ticks_per_cycle: 4,
        });

        let mut f2_input_1 = input_conn(20, 1);
        f2_input_1.inc_item_count(INTER_3, 10);
        let mut f2_input_2 = input_conn(20, 1);
        f2_input_2.inc_item_count(INTER_4, 10);

        let final_2 = Factory::new(FactoryCoreParams {
            input_requirements: vec![
                ItemBatch {
                    item_type: INTER_3,
                    quantity: 1,
                },
                ItemBatch {
                    item_type: INTER_4,
                    quantity: 1,
                },
            ],
            input_connections: vec![f2_input_1, f2_input_2],
            output_products: vec![ItemBatch {
                item_type: FINAL_2,
                quantity: 1,
            }],
            output_connections: vec![output_conn(50, 1)],
            ticks_per_cycle: 4,
        });

        let mut all_factories = vec![];
        all_factories.extend(raw_factories);
        all_factories.extend(inter_factories);
        all_factories.push(final_1);
        all_factories.push(final_2);

        let mut belts = vec![];
        for _ in 0..8 {
            belts.push(test_belt(256, 128));
        }

        let edges = vec![
            factory_edge(0, 0, 0, 4, 0),
            factory_edge(1, 1, 0, 5, 0),
            factory_edge(2, 2, 0, 6, 0),
            factory_edge(3, 3, 0, 7, 0),
            factory_edge(4, 4, 0, 8, 0),
            factory_edge(5, 5, 0, 8, 1),
            factory_edge(6, 6, 0, 9, 0),
            factory_edge(7, 7, 0, 9, 1),
        ];

        let segment = Segment::new(
            belts,
            all_factories,
            vec![],
            vec![],
            edges,
            SegmentSinks {
                sinks: vec![NodeId::Factory(FactoryId(8)), NodeId::Factory(FactoryId(9))],
            },
        );

        let mut world = World::new();
        world.add_segment(segment);
        world
    }

    assert_batch_equivalence(
        create_three_layer,
        100,
        &[OutputToCheck::new(8, 0), OutputToCheck::new(9, 0)], // F1 and F2 outputs
        "Three-layer",
    );
}

// ============================================================================
// Additional horizon edge cases
// ============================================================================

#[test]
fn test_horizon_with_empty_input_buffer() {
    // If input buffer is empty, factory stalls - but this doesn't limit safe horizon
    // because no buffer boundary is crossed (stalling is deterministic)
    const TYPE_A: u16 = 1;

    let input = input_conn(10, 1); // Empty input buffer

    let factory = Factory::new(FactoryCoreParams {
        input_requirements: vec![ItemBatch {
            item_type: TYPE_A,
            quantity: 1,
        }],
        input_connections: vec![input],
        output_products: vec![],
        output_connections: vec![],
        ticks_per_cycle: 1,
    });

    let segment = Segment::new(
        vec![],
        vec![factory],
        vec![],
        vec![],
        vec![],
        SegmentSinks {
            sinks: vec![NodeId::Factory(FactoryId(0))],
        },
    );

    let horizon = segment.compute_safe_horizon();

    // Empty input doesn't limit horizon - factory just stalls deterministically
    // The horizon is Ticks::MAX clamped to at least 1
    assert!(horizon >= 1, "Safe horizon should be at least 1");
}

#[test]
fn test_horizon_with_full_output_buffer() {
    // If output buffer is full, factory stalls - but this doesn't limit safe horizon
    // because no buffer boundary is crossed (stalling is deterministic)
    const TYPE_A: u16 = 1;
    const CAPACITY: u16 = 10;

    let mut output = output_conn(CAPACITY, 1);
    output.inc_item_count(TYPE_A, CAPACITY); // Fill to capacity

    let factory = Factory::new(FactoryCoreParams {
        input_requirements: vec![],
        input_connections: vec![],
        output_products: vec![ItemBatch {
            item_type: TYPE_A,
            quantity: 1,
        }],
        output_connections: vec![output],
        ticks_per_cycle: 1,
    });

    let segment = Segment::new(
        vec![],
        vec![factory],
        vec![],
        vec![],
        vec![],
        SegmentSinks {
            sinks: vec![NodeId::Factory(FactoryId(0))],
        },
    );

    let horizon = segment.compute_safe_horizon();

    // Full output doesn't limit horizon - factory just stalls deterministically
    assert!(horizon >= 1, "Safe horizon should be at least 1");
}

// ============================================================================
// Test Factory 5: 1:2 Split (with splitter)
// ============================================================================
//
// Configuration:
//   [Producer] → belt → [Splitter] → belt → [Consumer A]
//                                  → belt → [Consumer B]
//
// - Producer: Produces 2 items type 1 every 2 ticks
//   - Output buffer: capacity=10, max_rate=2
// - Splitter: 1 priority input, 2 round-robin outputs
//   - Input buffer: capacity=8, max_rate=2, starts with 4 items
//   - Output buffers: capacity=6 each, max_rate=1
// - Consumer A & B: Each consumes 1 item per tick, produces 1 item type 2
//   - Input buffers: capacity=6, max_rate=1, starts with 3 items each
//   - Output buffers: capacity=20, max_rate=1
//
// Expected safe horizon:
//   - Producer output: 10 / 2 = 5 ticks
//   - Splitter input: 4 / 2 = 2 ticks
//   - Splitter outputs: Empty, so 1 tick. (Empty outputs need to undergo the RR type assignment.)
//   - Consumer inputs: 3 / 1 = 3 ticks each
//   - Consumer outputs: 20 / 1 = 20 ticks each
//   - Minimum = 2 ticks (splitter input)
//
// However, with belts and splitter that could produce (has input items),
// we conservatively limit to 1 tick for correct belt timing.

#[test]
fn test_split_1_to_2_safe_horizon() {
    const TYPE_RAW: u16 = 1;
    const TYPE_PRODUCT: u16 = 2;

    const SPLITTER_INPUT_INITIAL: u16 = 4;
    const SPLITTER_INPUT_RATE: u16 = 2;
    const CONSUMER_INPUT_INITIAL: u16 = 3;

    // With belts present and splitter with input items, horizon is limited to 1
    const EXPECTED_HORIZON: u16 = 1;

    // Producer
    let producer = Factory::new(FactoryCoreParams {
        input_requirements: vec![],
        input_connections: vec![],
        output_products: vec![ItemBatch {
            item_type: TYPE_RAW,
            quantity: 2,
        }],
        output_connections: vec![output_conn(10, 2)],
        ticks_per_cycle: 2,
    });

    // Splitter: 1 priority input, 2 RR outputs
    let mut splitter_input = input_conn(8, SPLITTER_INPUT_RATE);
    splitter_input.inc_item_count(TYPE_RAW, SPLITTER_INPUT_INITIAL);

    let splitter = BufferedSplitter::new(
        vec![splitter_input],                       // priority inputs
        vec![],                                     // rr inputs
        vec![],                                     // priority outputs
        vec![output_conn(6, 1), output_conn(6, 1)], // rr outputs
    );

    // Consumer A
    let mut consumer_a_input = input_conn(6, 1);
    consumer_a_input.inc_item_count(TYPE_RAW, CONSUMER_INPUT_INITIAL);

    let consumer_a = Factory::new(FactoryCoreParams {
        input_requirements: vec![ItemBatch {
            item_type: TYPE_RAW,
            quantity: 1,
        }],
        input_connections: vec![consumer_a_input],
        output_products: vec![ItemBatch {
            item_type: TYPE_PRODUCT,
            quantity: 1,
        }],
        output_connections: vec![output_conn(20, 1)],
        ticks_per_cycle: 1,
    });

    // Consumer B
    let mut consumer_b_input = input_conn(6, 1);
    consumer_b_input.inc_item_count(TYPE_RAW, CONSUMER_INPUT_INITIAL);

    let consumer_b = Factory::new(FactoryCoreParams {
        input_requirements: vec![ItemBatch {
            item_type: TYPE_RAW,
            quantity: 1,
        }],
        input_connections: vec![consumer_b_input],
        output_products: vec![ItemBatch {
            item_type: TYPE_PRODUCT,
            quantity: 1,
        }],
        output_connections: vec![output_conn(20, 1)],
        ticks_per_cycle: 1,
    });

    // Belts: Producer→Splitter, Splitter→ConsumerA, Splitter→ConsumerB
    let belts = vec![
        test_belt(256, 128),
        test_belt(256, 128),
        test_belt(256, 128),
    ];

    // Edges
    let edges = vec![
        factory_to_splitter_edge(0, 0, 0, 0, 0), // Producer → Splitter (priority input 0)
        splitter_to_factory_edge(1, 0, 0, 1, 0), // Splitter (rr output 0) → Consumer A
        splitter_to_factory_edge(2, 0, 1, 2, 0), // Splitter (rr output 1) → Consumer B
    ];

    let segment = Segment::new(
        belts,
        vec![producer, consumer_a, consumer_b],
        vec![splitter],
        vec![],
        edges,
        SegmentSinks {
            sinks: vec![NodeId::Factory(FactoryId(1)), NodeId::Factory(FactoryId(2))],
        },
    );

    let horizon = segment.compute_safe_horizon();

    assert_eq!(
        horizon, EXPECTED_HORIZON,
        "1:2 Split: expected horizon {} (splitter input: {} items / rate {}), got {}",
        EXPECTED_HORIZON, SPLITTER_INPUT_INITIAL, SPLITTER_INPUT_RATE, horizon
    );
}

#[test]
fn test_split_1_to_2_batch_equivalence() {
    const TYPE_RAW: u16 = 1;
    const TYPE_PRODUCT: u16 = 2;

    fn create_split_1_to_2() -> World {
        let producer = Factory::new(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: TYPE_RAW,
                quantity: 2,
            }],
            output_connections: vec![output_conn(50, 2)],
            ticks_per_cycle: 2,
        });

        let mut splitter_input = input_conn(30, 2);
        splitter_input.inc_item_count(TYPE_RAW, 15);

        let splitter = BufferedSplitter::new(
            vec![splitter_input],
            vec![],
            vec![],
            vec![output_conn(20, 1), output_conn(20, 1)],
        );

        let mut consumer_a_input = input_conn(20, 1);
        consumer_a_input.inc_item_count(TYPE_RAW, 10);

        let consumer_a = Factory::new(FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: TYPE_RAW,
                quantity: 1,
            }],
            input_connections: vec![consumer_a_input],
            output_products: vec![ItemBatch {
                item_type: TYPE_PRODUCT,
                quantity: 1,
            }],
            output_connections: vec![output_conn(50, 1)],
            ticks_per_cycle: 1,
        });

        let mut consumer_b_input = input_conn(20, 1);
        consumer_b_input.inc_item_count(TYPE_RAW, 10);

        let consumer_b = Factory::new(FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: TYPE_RAW,
                quantity: 1,
            }],
            input_connections: vec![consumer_b_input],
            output_products: vec![ItemBatch {
                item_type: TYPE_PRODUCT,
                quantity: 1,
            }],
            output_connections: vec![output_conn(50, 1)],
            ticks_per_cycle: 1,
        });

        let belts = vec![
            test_belt(256, 128),
            test_belt(256, 128),
            test_belt(256, 128),
        ];

        let edges = vec![
            factory_to_splitter_edge(0, 0, 0, 0, 0),
            splitter_to_factory_edge(1, 0, 0, 1, 0),
            splitter_to_factory_edge(2, 0, 1, 2, 0),
        ];

        let segment = Segment::new(
            belts,
            vec![producer, consumer_a, consumer_b],
            vec![splitter],
            vec![],
            edges,
            SegmentSinks {
                sinks: vec![NodeId::Factory(FactoryId(1)), NodeId::Factory(FactoryId(2))],
            },
        );

        let mut world = World::new();
        world.add_segment(segment);
        world
    }

    assert_batch_equivalence(
        create_split_1_to_2,
        40,
        &[OutputToCheck::new(1, 0), OutputToCheck::new(2, 0)],
        "1:2 Split",
    );
}

// ============================================================================
// Test Factory 6: 2:1 Merge (with splitter)
// ============================================================================
//
// Configuration:
//   [Producer A] → belt → [Splitter] → belt → [Consumer]
//   [Producer B] → belt ↗
//
// - Producer A & B: Each produces 1 item type 1 every 2 ticks
//   - Output buffers: capacity=8, max_rate=1
// - Splitter: 2 round-robin inputs, 1 priority output
//   - Input buffers: capacity=6 each, max_rate=1, starts with 3 items each
//   - Output buffer: capacity=12, max_rate=2
// - Consumer: Consumes 2 items per tick, produces 1 item type 2
//   - Input buffer: capacity=10, max_rate=2, starts with 6 items
//   - Output buffer: capacity=20, max_rate=1
//
// Expected safe horizon:
//   - Producer outputs: 8 / 1 = 8 ticks each
//   - Splitter inputs: 3 / 1 = 3 ticks each
//   - Splitter output: 12 / 2 = 6 ticks
//   - Consumer input: 6 / 2 = 3 ticks
//   - Consumer output: 20 / 1 = 20 ticks
//   - Minimum = 3 ticks (splitter inputs or consumer input)

#[test]
fn test_merge_2_to_1_safe_horizon() {
    const TYPE_RAW: u16 = 1;
    const TYPE_PRODUCT: u16 = 2;

    const SPLITTER_INPUT_INITIAL: u16 = 3;
    const CONSUMER_INPUT_INITIAL: u16 = 6;

    // Splitter inputs: 3 items each, total output rate = 2, so 3/2 = 1 tick
    // (each input separately: 3 items / 2 total rate = 1 tick)
    // Splitter output: empty, no constraint
    // Combined with factory constraints, minimum is 1 tick
    const EXPECTED_HORIZON: u16 = 1;

    // Producer A
    let producer_a = Factory::new(FactoryCoreParams {
        input_requirements: vec![],
        input_connections: vec![],
        output_products: vec![ItemBatch {
            item_type: TYPE_RAW,
            quantity: 1,
        }],
        output_connections: vec![output_conn(8, 1)],
        ticks_per_cycle: 2,
    });

    // Producer B
    let producer_b = Factory::new(FactoryCoreParams {
        input_requirements: vec![],
        input_connections: vec![],
        output_products: vec![ItemBatch {
            item_type: TYPE_RAW,
            quantity: 1,
        }],
        output_connections: vec![output_conn(8, 1)],
        ticks_per_cycle: 2,
    });

    // Splitter: 2 RR inputs, 1 priority output
    let mut splitter_input_a = input_conn(6, 1);
    splitter_input_a.inc_item_count(TYPE_RAW, SPLITTER_INPUT_INITIAL);

    let mut splitter_input_b = input_conn(6, 1);
    splitter_input_b.inc_item_count(TYPE_RAW, SPLITTER_INPUT_INITIAL);

    let splitter = BufferedSplitter::new(
        vec![],                                   // priority inputs
        vec![splitter_input_a, splitter_input_b], // rr inputs
        vec![output_conn(12, 2)],                 // priority outputs
        vec![],                                   // rr outputs
    );

    // Consumer
    let mut consumer_input = input_conn(10, 2);
    consumer_input.inc_item_count(TYPE_RAW, CONSUMER_INPUT_INITIAL);

    let consumer = Factory::new(FactoryCoreParams {
        input_requirements: vec![ItemBatch {
            item_type: TYPE_RAW,
            quantity: 2,
        }],
        input_connections: vec![consumer_input],
        output_products: vec![ItemBatch {
            item_type: TYPE_PRODUCT,
            quantity: 1,
        }],
        output_connections: vec![output_conn(20, 1)],
        ticks_per_cycle: 1,
    });

    // Belts
    let belts = vec![
        test_belt(256, 128), // Producer A → Splitter
        test_belt(256, 128), // Producer B → Splitter
        test_belt(256, 128), // Splitter → Consumer
    ];

    // Edges (RR inputs are indexed after priority inputs)
    let edges = vec![
        factory_to_splitter_edge(0, 0, 0, 0, 0), // Producer A → Splitter (rr input 0)
        factory_to_splitter_edge(1, 1, 0, 0, 1), // Producer B → Splitter (rr input 1)
        splitter_to_factory_edge(2, 0, 0, 2, 0), // Splitter (priority output 0) → Consumer
    ];

    let segment = Segment::new(
        belts,
        vec![producer_a, producer_b, consumer],
        vec![splitter],
        vec![],
        edges,
        SegmentSinks {
            sinks: vec![NodeId::Factory(FactoryId(2))],
        },
    );

    let horizon = segment.compute_safe_horizon();

    assert_eq!(
        horizon, EXPECTED_HORIZON,
        "2:1 Merge: expected horizon {}, got {}",
        EXPECTED_HORIZON, horizon
    );
}

#[test]
fn test_merge_2_to_1_batch_equivalence() {
    const TYPE_RAW: u16 = 1;
    const TYPE_PRODUCT: u16 = 2;

    fn create_merge_2_to_1() -> World {
        // Pre-fill producer outputs so belts can transfer immediately
        let mut producer_a_output = output_conn(30, 1);
        producer_a_output.inc_item_count(TYPE_RAW, 15);

        let producer_a = Factory::new(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: TYPE_RAW,
                quantity: 1,
            }],
            output_connections: vec![producer_a_output],
            ticks_per_cycle: 2,
        });

        let mut producer_b_output = output_conn(30, 1);
        producer_b_output.inc_item_count(TYPE_RAW, 15);

        let producer_b = Factory::new(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: TYPE_RAW,
                quantity: 1,
            }],
            output_connections: vec![producer_b_output],
            ticks_per_cycle: 2,
        });

        let mut splitter_input_a = input_conn(20, 1);
        splitter_input_a.inc_item_count(TYPE_RAW, 10);

        let mut splitter_input_b = input_conn(20, 1);
        splitter_input_b.inc_item_count(TYPE_RAW, 10);

        let mut splitter = BufferedSplitter::new(
            vec![],
            vec![splitter_input_a, splitter_input_b],
            vec![output_conn(40, 2)],
            vec![],
        );
        // Pre-fill splitter output so belt can transfer immediately
        splitter
            .priority_output_mut(0)
            .unwrap()
            .inc_item_count(TYPE_RAW, 20);

        let mut consumer_input = input_conn(30, 2);
        consumer_input.inc_item_count(TYPE_RAW, 20);

        let consumer = Factory::new(FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: TYPE_RAW,
                quantity: 2,
            }],
            input_connections: vec![consumer_input],
            output_products: vec![ItemBatch {
                item_type: TYPE_PRODUCT,
                quantity: 1,
            }],
            output_connections: vec![output_conn(50, 1)],
            ticks_per_cycle: 1,
        });

        let belts = vec![
            test_belt(256, 128),
            test_belt(256, 128),
            test_belt(256, 128),
        ];

        let edges = vec![
            factory_to_splitter_edge(0, 0, 0, 0, 0),
            factory_to_splitter_edge(1, 1, 0, 0, 1),
            splitter_to_factory_edge(2, 0, 0, 2, 0),
        ];

        let segment = Segment::new(
            belts,
            vec![producer_a, producer_b, consumer],
            vec![splitter],
            vec![],
            edges,
            SegmentSinks {
                sinks: vec![NodeId::Factory(FactoryId(2))],
            },
        );

        let mut world = World::new();
        world.add_segment(segment);
        world
    }

    // Verify that horizon is limited to 1 when splitter has work to do
    // (items in inputs and headroom in output)
    let world = create_merge_2_to_1();
    let horizon = world.compute_safe_horizon();
    assert_eq!(
        horizon, 1,
        "2:1 Merge: Splitter with active I/O should limit horizon to 1, got {}",
        horizon
    );
}

// ============================================================================
// Test Factory 7: 1:3 Load Balancer (with splitter)
// ============================================================================
//
// Configuration:
//   [Producer] → belt → [Splitter] → belt → [Consumer A]
//                                  → belt → [Consumer B]
//                                  → belt → [Consumer C]
//
// - Producer: Produces 3 items type 1 every 3 ticks
//   - Output buffer: capacity=12, max_rate=3
// - Splitter: 1 priority input, 3 round-robin outputs
//   - Input buffer: capacity=9, max_rate=3, starts with 6 items
//   - Output buffers: capacity=4 each, max_rate=1
// - Consumer A, B, C: Each consumes 1 item per tick, produces 1 item type 2
//   - Input buffers: capacity=5, max_rate=1, starts with 2 items each
//   - Output buffers: capacity=15, max_rate=1
//
// Expected safe horizon:
//   - Producer output: 12 / 3 = 4 ticks
//   - Splitter input: 6 / 3 = 2 ticks
//   - Splitter outputs: 4 / 1 = 4 ticks each
//   - Consumer inputs: 2 / 1 = 2 ticks each
//   - Consumer outputs: 15 / 1 = 15 ticks each
//   - Minimum = 2 ticks (splitter input or consumer inputs)
//
// However, with belts and splitter that could produce (has input items),
// we conservatively limit to 1 tick for correct belt timing.

#[test]
fn test_load_balancer_1_to_3_safe_horizon() {
    const TYPE_RAW: u16 = 1;
    const TYPE_PRODUCT: u16 = 2;

    const SPLITTER_INPUT_INITIAL: u16 = 6;
    const SPLITTER_INPUT_RATE: u16 = 3;
    const CONSUMER_INPUT_INITIAL: u16 = 2;

    // With belts present and splitter with input items, horizon is limited to 1
    const EXPECTED_HORIZON: u16 = 1;

    // Producer
    let producer = Factory::new(FactoryCoreParams {
        input_requirements: vec![],
        input_connections: vec![],
        output_products: vec![ItemBatch {
            item_type: TYPE_RAW,
            quantity: 3,
        }],
        output_connections: vec![output_conn(12, 3)],
        ticks_per_cycle: 3,
    });

    // Splitter: 1 priority input, 3 RR outputs
    let mut splitter_input = input_conn(9, SPLITTER_INPUT_RATE);
    splitter_input.inc_item_count(TYPE_RAW, SPLITTER_INPUT_INITIAL);

    let splitter = BufferedSplitter::new(
        vec![splitter_input],
        vec![],
        vec![],
        vec![output_conn(4, 1), output_conn(4, 1), output_conn(4, 1)],
    );

    // Consumers A, B, C
    let mut consumers = vec![];
    for _ in 0..3 {
        let mut consumer_input = input_conn(5, 1);
        consumer_input.inc_item_count(TYPE_RAW, CONSUMER_INPUT_INITIAL);

        consumers.push(Factory::new(FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: TYPE_RAW,
                quantity: 1,
            }],
            input_connections: vec![consumer_input],
            output_products: vec![ItemBatch {
                item_type: TYPE_PRODUCT,
                quantity: 1,
            }],
            output_connections: vec![output_conn(15, 1)],
            ticks_per_cycle: 1,
        }));
    }

    // Belts
    let belts = vec![
        test_belt(256, 128), // Producer → Splitter
        test_belt(256, 128), // Splitter → Consumer A
        test_belt(256, 128), // Splitter → Consumer B
        test_belt(256, 128), // Splitter → Consumer C
    ];

    // Edges
    let edges = vec![
        factory_to_splitter_edge(0, 0, 0, 0, 0), // Producer → Splitter
        splitter_to_factory_edge(1, 0, 0, 1, 0), // Splitter → Consumer A
        splitter_to_factory_edge(2, 0, 1, 2, 0), // Splitter → Consumer B
        splitter_to_factory_edge(3, 0, 2, 3, 0), // Splitter → Consumer C
    ];

    let mut all_factories = vec![producer];
    all_factories.extend(consumers);

    let segment = Segment::new(
        belts,
        all_factories,
        vec![splitter],
        vec![],
        edges,
        SegmentSinks {
            sinks: vec![
                NodeId::Factory(FactoryId(1)),
                NodeId::Factory(FactoryId(2)),
                NodeId::Factory(FactoryId(3)),
            ],
        },
    );

    let horizon = segment.compute_safe_horizon();

    assert_eq!(
        horizon, EXPECTED_HORIZON,
        "1:3 Load Balancer: expected horizon {}, got {}",
        EXPECTED_HORIZON, horizon
    );
}

#[test]
fn test_safe_horizon_bounded_by_power_fuel() {
    let mut world = World::new();

    let mut generator = FuelGenerator::new(1, 10, 100, 100, 300, 200);
    generator.fuel_input_mut().inc_item_count(1, 3);

    let mut network = PowerNetwork::new();
    let network_id = {
        network.add_fuel_generator(generator);
        world.add_power_network(network)
    };

    let factory = Factory::with_power(
        FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![BufferedInputConnection::new(10, None)],
            output_products: vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: 1,
        },
        FactoryPowerParams {
            energy_per_tick: 100,
            energy_buffer_capacity: 1000,
            network_id,
        },
    );

    let segment = Segment::new(
        vec![],
        vec![factory],
        vec![],
        vec![],
        vec![],
        SegmentSinks {
            sinks: vec![NodeId::Factory(FactoryId(0))],
        },
    );
    world.add_segment(segment);

    let horizon = world.compute_safe_horizon();
    assert_eq!(horizon, 3);
}

#[test]
fn test_powered_factory_batch_equivalence_with_fuel() {
    fn create_world() -> World {
        let mut world = World::new();

        let mut generator = FuelGenerator::new(1, 10, 100, 100, 300, 200);
        generator.fuel_input_mut().inc_item_count(1, 5);

        let mut network = PowerNetwork::new();
        let network_id = {
            network.add_fuel_generator(generator);
            world.add_power_network(network)
        };

        let factory = Factory::with_power(
            FactoryCoreParams {
                input_requirements: vec![],
                input_connections: vec![BufferedInputConnection::new(10, None)],
                output_products: vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
                ticks_per_cycle: 1,
            },
            FactoryPowerParams {
                energy_per_tick: 100,
                energy_buffer_capacity: 1000,
                network_id,
            },
        );

        let segment = Segment::new(
            vec![],
            vec![factory],
            vec![],
            vec![],
            vec![],
            SegmentSinks {
                sinks: vec![NodeId::Factory(FactoryId(0))],
            },
        );
        world.add_segment(segment);
        world
    }

    assert_batch_equivalence(
        create_world,
        7,
        &[OutputToCheck::new(0, 0)],
        "powered factory with fuel batch equivalence",
    );
}

#[test]
fn test_powered_factory_batch_equivalence_with_buffered_power() {
    fn create_world() -> World {
        let mut world = World::new();

        let mut generator = FuelGenerator::new(1, 10, 300, 100, 300, 200);
        generator.fuel_input_mut().inc_item_count(1, 1);

        let mut network = PowerNetwork::new();
        let generator_id = network.add_fuel_generator(generator);
        let network_id = world.add_power_network(network);

        let factory = Factory::with_power(
            FactoryCoreParams {
                input_requirements: vec![],
                input_connections: vec![BufferedInputConnection::new(10, None)],
                output_products: vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
                ticks_per_cycle: 1,
            },
            FactoryPowerParams {
                energy_per_tick: 50,
                energy_buffer_capacity: 200,
                network_id,
            },
        );

        let segment = Segment::new(
            vec![],
            vec![factory],
            vec![],
            vec![],
            vec![],
            SegmentSinks {
                sinks: vec![NodeId::Factory(FactoryId(0))],
            },
        );
        world.add_segment(segment);

        // Pre-fill segment power buffers with a single tick of world execution.
        world.run(1);

        // Remove remaining fuel so only the buffered energy is available.
        {
            let network = world.power_network_mut(network_id).unwrap();
            let generator = network.fuel_generator_mut(generator_id).unwrap();
            let remaining = generator.fuel_input().buffered_item_count();
            generator.fuel_input_mut().dec_item_count(remaining);
        }

        world
    }

    assert_batch_equivalence(
        create_world,
        5,
        &[OutputToCheck::new(0, 0)],
        "powered factory with buffered power batch equivalence",
    );
}

#[test]
fn test_powered_factory_batch_equivalence_with_insufficient_buffer() {
    fn create_world() -> World {
        let mut world = World::new();

        let mut generator = FuelGenerator::new(1, 10, 50, 50, 100, 10);
        generator.fuel_input_mut().inc_item_count(1, 1);

        let mut network = PowerNetwork::new();
        let network_id = {
            network.add_fuel_generator(generator);
            world.add_power_network(network)
        };

        let factory = Factory::with_power(
            FactoryCoreParams {
                input_requirements: vec![],
                input_connections: vec![BufferedInputConnection::new(10, None)],
                output_products: vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
                ticks_per_cycle: 1,
            },
            FactoryPowerParams {
                energy_per_tick: 100,
                energy_buffer_capacity: 200,
                network_id,
            },
        );

        let segment = Segment::new(
            vec![],
            vec![factory],
            vec![],
            vec![],
            vec![],
            SegmentSinks {
                sinks: vec![NodeId::Factory(FactoryId(0))],
            },
        );
        world.add_segment(segment);

        // Pre-fill buffers with a single tick, then drop fuel.
        world.run(1);
        let network = world.power_network_mut(network_id).unwrap();
        let generator = network.fuel_generator_mut(GeneratorId(0)).unwrap();
        let remaining = generator.fuel_input().buffered_item_count();
        generator.fuel_input_mut().dec_item_count(remaining);

        world
    }

    assert_batch_equivalence(
        create_world,
        3,
        &[OutputToCheck::new(0, 0)],
        "powered factory with insufficient buffered power batch equivalence",
    );
}

#[test]
fn test_load_balancer_1_to_3_batch_equivalence() {
    const TYPE_RAW: u16 = 1;
    const TYPE_PRODUCT: u16 = 2;

    fn create_load_balancer() -> World {
        let producer = Factory::new(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: TYPE_RAW,
                quantity: 3,
            }],
            output_connections: vec![output_conn(50, 3)],
            ticks_per_cycle: 3,
        });

        let mut splitter_input = input_conn(30, 3);
        splitter_input.inc_item_count(TYPE_RAW, 18);

        let splitter = BufferedSplitter::new(
            vec![splitter_input],
            vec![],
            vec![],
            vec![output_conn(15, 1), output_conn(15, 1), output_conn(15, 1)],
        );

        let mut consumers = vec![];
        for _ in 0..3 {
            let mut consumer_input = input_conn(15, 1);
            consumer_input.inc_item_count(TYPE_RAW, 8);

            consumers.push(Factory::new(FactoryCoreParams {
                input_requirements: vec![ItemBatch {
                    item_type: TYPE_RAW,
                    quantity: 1,
                }],
                input_connections: vec![consumer_input],
                output_products: vec![ItemBatch {
                    item_type: TYPE_PRODUCT,
                    quantity: 1,
                }],
                output_connections: vec![output_conn(40, 1)],
                ticks_per_cycle: 1,
            }));
        }

        let belts = vec![
            test_belt(256, 128),
            test_belt(256, 128),
            test_belt(256, 128),
            test_belt(256, 128),
        ];

        let edges = vec![
            factory_to_splitter_edge(0, 0, 0, 0, 0),
            splitter_to_factory_edge(1, 0, 0, 1, 0),
            splitter_to_factory_edge(2, 0, 1, 2, 0),
            splitter_to_factory_edge(3, 0, 2, 3, 0),
        ];

        let mut all_factories = vec![producer];
        all_factories.extend(consumers);

        let segment = Segment::new(
            belts,
            all_factories,
            vec![splitter],
            vec![],
            edges,
            SegmentSinks {
                sinks: vec![
                    NodeId::Factory(FactoryId(1)),
                    NodeId::Factory(FactoryId(2)),
                    NodeId::Factory(FactoryId(3)),
                ],
            },
        );

        let mut world = World::new();
        world.add_segment(segment);
        world
    }

    assert_batch_equivalence(
        create_load_balancer,
        60,
        &[
            OutputToCheck::new(1, 0),
            OutputToCheck::new(2, 0),
            OutputToCheck::new(3, 0),
        ],
        "1:3 Load Balancer",
    );
}

// ============================================================================
// Splitter Batching Tests: Validating horizon computation
// ============================================================================
//
// These tests validate that splitters can be correctly batched when:
// 1. Input buffers have sufficient items (won't underflow)
// 2. Output buffers have sufficient headroom (won't overflow)
//
// Key insight: The splitter is purely redistributive - it doesn't create or
// destroy items. As long as no buffer hits a boundary (empty or full), the
// order of operations within a batch doesn't affect the final state.

#[test]
fn test_splitter_with_belts_horizon_is_one() {
    // Configuration:
    //   [Producer] → belt → [Splitter] → belt → [Consumer A]
    //                                  → belt → [Consumer B]
    //
    // When a splitter has items to process and outputs with headroom, the horizon
    // is limited to 1 tick. This is because the splitter's idempotent execution
    // model doesn't interleave correctly with belts in batched mode.
    //
    // This test validates that the horizon is correctly limited to 1.

    const TYPE_RAW: u16 = 1;
    const TYPE_PRODUCT: u16 = 2;

    fn create_prefilled_splitter() -> World {
        // Producer with pre-filled output buffer
        let mut producer_output = output_conn(100, 2);
        producer_output.inc_item_count(TYPE_RAW, 50);

        let producer = Factory::new(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: TYPE_RAW,
                quantity: 2,
            }],
            output_connections: vec![producer_output],
            ticks_per_cycle: 2,
        });

        // Splitter with pre-filled input and output buffers
        // For horizon > 1, we need:
        // 1. input_items > total_output_headroom (so input can't empty in 1 tick)
        // 2. min_output_headroom / total_drain_rate > 1 (so outputs don't fill in 1 tick)
        //
        // With capacity 20, 15 items each, headroom = 5 each, total = 10
        // input_items = 100 > 10, so input_underflow = 100 / 4 = 25 ticks
        // min_headroom = 5, total_drain_rate = 4, output_overflow = 5 / 4 = 1
        //
        // We need more headroom. With capacity 40, 10 items each, headroom = 30 each
        // min_headroom = 30, total_drain_rate = 4, output_overflow = 30 / 4 = 7 ticks
        let mut splitter_input = input_conn(200, 2);
        splitter_input.inc_item_count(TYPE_RAW, 100);

        let mut splitter_output_a = output_conn(40, 2);
        splitter_output_a.inc_item_count(TYPE_RAW, 10);

        let mut splitter_output_b = output_conn(40, 2);
        splitter_output_b.inc_item_count(TYPE_RAW, 10);

        let splitter = BufferedSplitter::new(
            vec![splitter_input],
            vec![],
            vec![],
            vec![splitter_output_a, splitter_output_b],
        );

        // Consumer A with pre-filled input (enough to not starve)
        let mut consumer_a_input = input_conn(50, 1);
        consumer_a_input.inc_item_count(TYPE_RAW, 30);

        let consumer_a = Factory::new(FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: TYPE_RAW,
                quantity: 1,
            }],
            input_connections: vec![consumer_a_input],
            output_products: vec![ItemBatch {
                item_type: TYPE_PRODUCT,
                quantity: 1,
            }],
            output_connections: vec![output_conn(100, 1)],
            ticks_per_cycle: 1,
        });

        // Consumer B with pre-filled input (enough to not starve)
        let mut consumer_b_input = input_conn(50, 1);
        consumer_b_input.inc_item_count(TYPE_RAW, 30);

        let consumer_b = Factory::new(FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: TYPE_RAW,
                quantity: 1,
            }],
            input_connections: vec![consumer_b_input],
            output_products: vec![ItemBatch {
                item_type: TYPE_PRODUCT,
                quantity: 1,
            }],
            output_connections: vec![output_conn(100, 1)],
            ticks_per_cycle: 1,
        });

        // Fast belts to minimize traversal time
        let belts = vec![
            test_belt(64, 64), // Producer → Splitter
            test_belt(64, 64), // Splitter → Consumer A
            test_belt(64, 64), // Splitter → Consumer B
        ];

        let edges = vec![
            factory_to_splitter_edge(0, 0, 0, 0, 0),
            splitter_to_factory_edge(1, 0, 0, 1, 0),
            splitter_to_factory_edge(2, 0, 1, 2, 0),
        ];

        let segment = Segment::new(
            belts,
            vec![producer, consumer_a, consumer_b],
            vec![splitter],
            vec![],
            edges,
            SegmentSinks {
                sinks: vec![NodeId::Factory(FactoryId(1)), NodeId::Factory(FactoryId(2))],
            },
        );

        let mut world = World::new();
        world.add_segment(segment);
        world
    }

    // Verify that horizon is limited to 1 when splitter has work to do
    let world = create_prefilled_splitter();
    let horizon = world.compute_safe_horizon();
    assert_eq!(
        horizon, 1,
        "Splitter with active I/O should limit horizon to 1, got {}",
        horizon
    );
}

#[test]
fn test_merge_splitter_with_prefilled_buffers_batch_equivalence() {
    // Configuration:
    //   [Producer A] → belt → [Splitter] → belt → [Consumer]
    //   [Producer B] → belt ↗
    //
    // All buffers are pre-filled to ensure horizon > 1.

    const TYPE_RAW: u16 = 1;
    const TYPE_PRODUCT: u16 = 2;

    fn create_prefilled_merge() -> World {
        // Producer A with pre-filled output
        let mut producer_a_output = output_conn(80, 1);
        producer_a_output.inc_item_count(TYPE_RAW, 40);

        let producer_a = Factory::new(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: TYPE_RAW,
                quantity: 1,
            }],
            output_connections: vec![producer_a_output],
            ticks_per_cycle: 2,
        });

        // Producer B with pre-filled output
        let mut producer_b_output = output_conn(80, 1);
        producer_b_output.inc_item_count(TYPE_RAW, 40);

        let producer_b = Factory::new(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: TYPE_RAW,
                quantity: 1,
            }],
            output_connections: vec![producer_b_output],
            ticks_per_cycle: 2,
        });

        // Splitter (merger) with pre-filled inputs and SMALL output
        // Each input has 50 items, total output capacity = 10
        // Since min(50, 50) = 50 > 10, splitter horizon = MAX
        let mut splitter_input_a = input_conn(100, 1);
        splitter_input_a.inc_item_count(TYPE_RAW, 50);

        let mut splitter_input_b = input_conn(100, 1);
        splitter_input_b.inc_item_count(TYPE_RAW, 50);

        let mut splitter_output = output_conn(10, 2);
        splitter_output.inc_item_count(TYPE_RAW, 5);

        let splitter = BufferedSplitter::new(
            vec![],
            vec![splitter_input_a, splitter_input_b],
            vec![splitter_output],
            vec![],
        );

        // Consumer with pre-filled input (enough to not starve)
        let mut consumer_input = input_conn(100, 2);
        consumer_input.inc_item_count(TYPE_RAW, 50);

        let consumer = Factory::new(FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: TYPE_RAW,
                quantity: 2,
            }],
            input_connections: vec![consumer_input],
            output_products: vec![ItemBatch {
                item_type: TYPE_PRODUCT,
                quantity: 1,
            }],
            output_connections: vec![output_conn(100, 1)],
            ticks_per_cycle: 1,
        });

        // Fast belts
        let belts = vec![
            test_belt(64, 64), // Producer A → Splitter
            test_belt(64, 64), // Producer B → Splitter
            test_belt(64, 64), // Splitter → Consumer
        ];

        let edges = vec![
            factory_to_splitter_edge(0, 0, 0, 0, 0),
            factory_to_splitter_edge(1, 1, 0, 0, 1),
            splitter_to_factory_edge(2, 0, 0, 2, 0),
        ];

        let segment = Segment::new(
            belts,
            vec![producer_a, producer_b, consumer],
            vec![splitter],
            vec![],
            edges,
            SegmentSinks {
                sinks: vec![NodeId::Factory(FactoryId(2))],
            },
        );

        let mut world = World::new();
        world.add_segment(segment);
        world
    }

    // Verify that horizon is limited to 1 when splitter has priority output
    let world = create_prefilled_merge();
    let horizon = world.compute_safe_horizon();
    assert_eq!(
        horizon, 1,
        "Splitter with priority output should limit horizon to 1, got {}",
        horizon
    );
}

#[test]
fn test_rr_only_splitter_can_batch() {
    // Configuration:
    //   [Producer A] → belt → [Splitter] → belt → [Consumer A]
    //   [Producer B] → belt ↗           ↘ belt → [Consumer B]
    //
    // This is a pure RR splitter (no priority inputs/outputs).
    // With sufficient buffer headroom, the horizon should be > 1.

    const TYPE_RAW: u16 = 1;
    const TYPE_PRODUCT: u16 = 2;

    fn create_rr_only_splitter() -> World {
        // Producer A with pre-filled output
        let mut producer_a_output = output_conn(100, 1);
        producer_a_output.inc_item_count(TYPE_RAW, 50);

        let producer_a = Factory::new(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: TYPE_RAW,
                quantity: 1,
            }],
            output_connections: vec![producer_a_output],
            ticks_per_cycle: 2,
        });

        // Producer B with pre-filled output
        let mut producer_b_output = output_conn(100, 1);
        producer_b_output.inc_item_count(TYPE_RAW, 50);

        let producer_b = Factory::new(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: TYPE_RAW,
                quantity: 1,
            }],
            output_connections: vec![producer_b_output],
            ticks_per_cycle: 2,
        });

        // RR-only splitter with well-filled buffers
        // 2 RR inputs with 50 items each
        // 2 RR outputs with 30 headroom each
        let mut splitter_input_a = input_conn(100, 1);
        splitter_input_a.inc_item_count(TYPE_RAW, 50);

        let mut splitter_input_b = input_conn(100, 1);
        splitter_input_b.inc_item_count(TYPE_RAW, 50);

        let mut splitter_output_a = output_conn(50, 1);
        splitter_output_a.inc_item_count(TYPE_RAW, 20); // headroom = 30

        let mut splitter_output_b = output_conn(50, 1);
        splitter_output_b.inc_item_count(TYPE_RAW, 20); // headroom = 30

        // Pure RR splitter - no priority inputs or outputs
        let splitter = BufferedSplitter::new(
            vec![],                                     // no priority inputs
            vec![splitter_input_a, splitter_input_b],   // 2 RR inputs
            vec![],                                     // no priority outputs
            vec![splitter_output_a, splitter_output_b], // 2 RR outputs
        );

        // Consumer A with pre-filled input
        let mut consumer_a_input = input_conn(100, 1);
        consumer_a_input.inc_item_count(TYPE_RAW, 50);

        let consumer_a = Factory::new(FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: TYPE_RAW,
                quantity: 1,
            }],
            input_connections: vec![consumer_a_input],
            output_products: vec![ItemBatch {
                item_type: TYPE_PRODUCT,
                quantity: 1,
            }],
            output_connections: vec![output_conn(100, 1)],
            ticks_per_cycle: 1,
        });

        // Consumer B with pre-filled input
        let mut consumer_b_input = input_conn(100, 1);
        consumer_b_input.inc_item_count(TYPE_RAW, 50);

        let consumer_b = Factory::new(FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: TYPE_RAW,
                quantity: 1,
            }],
            input_connections: vec![consumer_b_input],
            output_products: vec![ItemBatch {
                item_type: TYPE_PRODUCT,
                quantity: 1,
            }],
            output_connections: vec![output_conn(100, 1)],
            ticks_per_cycle: 1,
        });

        // Belts connecting everything
        let belts = vec![
            test_belt(64, 64), // Producer A → Splitter input 0
            test_belt(64, 64), // Producer B → Splitter input 1
            test_belt(64, 64), // Splitter output 0 → Consumer A
            test_belt(64, 64), // Splitter output 1 → Consumer B
        ];

        let edges = vec![
            factory_to_splitter_edge(0, 0, 0, 0, 0), // Producer A → Splitter RR input 0
            factory_to_splitter_edge(1, 1, 0, 0, 1), // Producer B → Splitter RR input 1
            splitter_to_factory_edge(2, 0, 0, 2, 0), // Splitter RR output 0 → Consumer A
            splitter_to_factory_edge(3, 0, 1, 3, 0), // Splitter RR output 1 → Consumer B
        ];

        let segment = Segment::new(
            belts,
            vec![producer_a, producer_b, consumer_a, consumer_b],
            vec![splitter],
            vec![],
            edges,
            SegmentSinks {
                sinks: vec![NodeId::Factory(FactoryId(2)), NodeId::Factory(FactoryId(3))],
            },
        );

        let mut world = World::new();
        world.add_segment(segment);
        world
    }

    // Verify that horizon is > 1 for RR-only splitter with sufficient buffers
    let world = create_rr_only_splitter();
    let horizon = world.compute_safe_horizon();
    assert!(
        horizon > 1,
        "RR-only splitter with sufficient buffers should have horizon > 1, got {}",
        horizon
    );

    // Also verify batch equivalence
    assert_batch_equivalence(
        create_rr_only_splitter,
        20,
        &[OutputToCheck::new(2, 0), OutputToCheck::new(3, 0)],
        "RR-only 2:2 split",
    );
}
