//! Integration tests for batch tick execution and safe horizon computation.
//!
//! These tests verify that:
//! 1. Safe horizon computation matches expected values based on buffer states
//! 2. Batch execution produces identical results to sequential execution
//!
//! Test factories are designed without splitters or cycles to validate the core
//! batch execution logic.

use factory_lib::logistics::buffered_connection::Connection;
use factory_lib::logistics::{Belt, BufferedInputConnection, BufferedOutputConnection};
use factory_lib::production::{Factory, FactoryCoreParams};
use factory_lib::types::ItemBatch;
use factory_lib::world::segment::{
    BeltId, ConnectionHandle, ConnectionKind, Edge, FactoryId, NodeId, Segment, SegmentSinks,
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
    const TICKS_TO_RUN: u16 = 30;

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

    let mut world_batched = create_lone_producer();
    let mut world_sequential = create_lone_producer();

    // Run batched
    world_batched.run_batched(TICKS_TO_RUN);

    // Run sequential
    for _ in 0..TICKS_TO_RUN {
        world_sequential.run(1);
    }

    let batched_output = world_batched
        .segment_mut(SegmentId(0))
        .unwrap()
        .factories_mut()[0]
        .output_connection_mut(0)
        .unwrap()
        .buffered_item_count();

    let sequential_output = world_sequential
        .segment_mut(SegmentId(0))
        .unwrap()
        .factories_mut()[0]
        .output_connection_mut(0)
        .unwrap()
        .buffered_item_count();

    assert_eq!(
        batched_output, sequential_output,
        "Lone producer: batched ({}) != sequential ({})",
        batched_output, sequential_output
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
        horizon, EXPECTED_HORIZON,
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
    const TICKS_TO_RUN: u16 = 50;

    fn create_linear_chain() -> World {
        let factory_a = Factory::new(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: TYPE_RAW,
                quantity: 3,
            }],
            output_connections: vec![output_conn(100, 3)],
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

    let mut world_batched = create_linear_chain();
    let mut world_sequential = create_linear_chain();

    world_batched.run_batched(TICKS_TO_RUN);

    for _ in 0..TICKS_TO_RUN {
        world_sequential.run(1);
    }

    // Compare Factory B's output
    let batched_output = world_batched
        .segment_mut(SegmentId(0))
        .unwrap()
        .factories_mut()[1]
        .output_connection_mut(0)
        .unwrap()
        .buffered_item_count();

    let sequential_output = world_sequential
        .segment_mut(SegmentId(0))
        .unwrap()
        .factories_mut()[1]
        .output_connection_mut(0)
        .unwrap()
        .buffered_item_count();

    assert_eq!(
        batched_output, sequential_output,
        "Linear chain: batched output ({}) != sequential output ({})",
        batched_output, sequential_output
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
        horizon, EXPECTED_HORIZON,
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
    const TICKS_TO_RUN: u16 = 60;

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

    let mut world_batched = create_convergent();
    let mut world_sequential = create_convergent();

    world_batched.run_batched(TICKS_TO_RUN);

    for _ in 0..TICKS_TO_RUN {
        world_sequential.run(1);
    }

    // Compare Factory C's output
    let batched_output = world_batched
        .segment_mut(SegmentId(0))
        .unwrap()
        .factories_mut()[2]
        .output_connection_mut(0)
        .unwrap()
        .buffered_item_count();

    let sequential_output = world_sequential
        .segment_mut(SegmentId(0))
        .unwrap()
        .factories_mut()[2]
        .output_connection_mut(0)
        .unwrap()
        .buffered_item_count();

    assert_eq!(
        batched_output, sequential_output,
        "Convergent: batched output ({}) != sequential output ({})",
        batched_output, sequential_output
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
            sinks: vec![
                NodeId::Factory(FactoryId(8)),
                NodeId::Factory(FactoryId(9)),
            ],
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

    const TICKS_TO_RUN: u16 = 100;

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
                sinks: vec![
                    NodeId::Factory(FactoryId(8)),
                    NodeId::Factory(FactoryId(9)),
                ],
            },
        );

        let mut world = World::new();
        world.add_segment(segment);
        world
    }

    let mut world_batched = create_three_layer();
    let mut world_sequential = create_three_layer();

    world_batched.run_batched(TICKS_TO_RUN);

    for _ in 0..TICKS_TO_RUN {
        world_sequential.run(1);
    }

    // Compare final outputs from F1 and F2
    let segment_b = world_batched.segment_mut(SegmentId(0)).unwrap();
    let segment_s = world_sequential.segment_mut(SegmentId(0)).unwrap();

    let f1_batched = segment_b.factories_mut()[8]
        .output_connection_mut(0)
        .unwrap()
        .buffered_item_count();
    let f1_sequential = segment_s.factories_mut()[8]
        .output_connection_mut(0)
        .unwrap()
        .buffered_item_count();

    let f2_batched = segment_b.factories_mut()[9]
        .output_connection_mut(0)
        .unwrap()
        .buffered_item_count();
    let f2_sequential = segment_s.factories_mut()[9]
        .output_connection_mut(0)
        .unwrap()
        .buffered_item_count();

    assert_eq!(
        f1_batched, f1_sequential,
        "Three-layer F1: batched ({}) != sequential ({})",
        f1_batched, f1_sequential
    );

    assert_eq!(
        f2_batched, f2_sequential,
        "Three-layer F2: batched ({}) != sequential ({})",
        f2_batched, f2_sequential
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
