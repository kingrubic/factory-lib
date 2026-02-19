//! Tests for improving coverage of the validation API.
//!
//! This test file targets uncovered paths in world/validation.rs including:
//! - ThroughputRate operations (add, min, simplify, can_satisfy)
//! - FlowGraph construction and queries
//! - Throughput validation (belt capacity, router bottlenecks, production deficits)
//! - Compilation eligibility checks
//! - Factory readiness validation

use factory_core::logistics::SlotLimitConfigRegistry;
use factory_core::world::Segment;
use factory_core::world::graph::GraphNode;
use factory_core::world::validation::{
    FlowEdge, FlowGraph, ThroughputRate, ValidationError, ValidationResult, gcd, lcm,
    validate_compilation_eligibility, validate_throughput,
};
use factory_types::{BeltId, FactoryId, RouterId, StorageId};

// =============================================================================
// ThroughputRate Tests
// =============================================================================

#[test]
fn test_throughput_rate_zero() {
    let zero = ThroughputRate::zero();
    assert_eq!(zero.items, 0);
    assert_eq!(zero.per_ticks, 1);
}

#[test]
fn test_throughput_rate_items_per_tick() {
    let rate = ThroughputRate::items_per_tick(5);
    assert_eq!(rate.items, 5);
    assert_eq!(rate.per_ticks, 1);
}

#[test]
fn test_throughput_rate_can_satisfy_zero_requirement() {
    let rate = ThroughputRate::new(10, 5);
    let zero = ThroughputRate::zero();
    assert!(rate.can_satisfy(&zero));
}

#[test]
fn test_throughput_rate_can_satisfy_insufficient() {
    let rate = ThroughputRate::new(10, 5); // 2 items/tick
    let required = ThroughputRate::new(15, 5); // 3 items/tick
    assert!(!rate.can_satisfy(&required));
}

#[test]
fn test_throughput_rate_can_satisfy_sufficient() {
    let rate = ThroughputRate::new(20, 5); // 4 items/tick
    let required = ThroughputRate::new(10, 5); // 2 items/tick
    assert!(rate.can_satisfy(&required));
}

#[test]
fn test_throughput_rate_can_satisfy_zero_per_ticks() {
    let rate = ThroughputRate::new(10, 0);
    let required = ThroughputRate::new(5, 10);
    assert!(!rate.can_satisfy(&required));
}

#[test]
fn test_throughput_rate_add_zero() {
    let rate = ThroughputRate::new(10, 5);
    let zero = ThroughputRate::zero();
    let result = rate.add(&zero);
    assert_eq!(result.items, 10);
    assert_eq!(result.per_ticks, 5);
}

#[test]
fn test_throughput_rate_add_same_denominator() {
    let rate1 = ThroughputRate::new(10, 5);
    let rate2 = ThroughputRate::new(5, 5);
    let result = rate1.add(&rate2);
    // (10/5 + 5/5) = 15/5 = 3/1 after simplification
    assert_eq!(result.items, 3);
    assert_eq!(result.per_ticks, 1);
}

#[test]
fn test_throughput_rate_add_different_denominators() {
    let rate1 = ThroughputRate::new(1, 2); // 0.5 items/tick
    let rate2 = ThroughputRate::new(1, 3); // 0.33 items/tick
    let result = rate1.add(&rate2);
    // 1/2 + 1/3 = 3/6 + 2/6 = 5/6
    assert_eq!(result.items, 5);
    assert_eq!(result.per_ticks, 6);
}

#[test]
fn test_throughput_rate_add_overflow_fallback() {
    // Create rates that would overflow when multiplying denominators
    let rate1 = ThroughputRate::new(1, u64::MAX / 2);
    let rate2 = ThroughputRate::new(1, u64::MAX / 2);
    let result = rate1.add(&rate2);
    // Should use fallback approximation
    assert!(result.items > 0);
}

#[test]
fn test_throughput_rate_min() {
    let rate1 = ThroughputRate::new(10, 5); // 2 items/tick
    let rate2 = ThroughputRate::new(15, 5); // 3 items/tick
    let result = rate1.min(&rate2);
    assert_eq!(result.items, 10);
    assert_eq!(result.per_ticks, 5);
}

#[test]
fn test_throughput_rate_simplify() {
    let rate = ThroughputRate::new(10, 5);
    let simplified = rate.simplify();
    assert_eq!(simplified.items, 2);
    assert_eq!(simplified.per_ticks, 1);
}

#[test]
fn test_throughput_rate_simplify_zero_items() {
    let rate = ThroughputRate::new(0, 5);
    let simplified = rate.simplify();
    assert_eq!(simplified.items, 0);
    assert_eq!(simplified.per_ticks, 5);
}

#[test]
fn test_throughput_rate_simplify_zero_ticks() {
    let rate = ThroughputRate::new(5, 0);
    let simplified = rate.simplify();
    assert_eq!(simplified.items, 5);
    assert_eq!(simplified.per_ticks, 0);
}

// =============================================================================
// GCD and LCM Tests
// =============================================================================

#[test]
fn test_gcd_basic() {
    assert_eq!(gcd(12, 8), 4);
    assert_eq!(gcd(17, 5), 1);
    assert_eq!(gcd(100, 50), 50);
}

#[test]
fn test_gcd_zero() {
    assert_eq!(gcd(0, 5), 5);
    assert_eq!(gcd(5, 0), 5);
    assert_eq!(gcd(0, 0), 0);
}

#[test]
fn test_lcm_basic() {
    assert_eq!(lcm(4, 6), 12);
    assert_eq!(lcm(3, 5), 15);
}

#[test]
fn test_lcm_zero() {
    assert_eq!(lcm(0, 5), 0);
    assert_eq!(lcm(5, 0), 0);
}

// =============================================================================
// FlowGraph Tests
// =============================================================================

#[test]
fn test_flow_graph_new() {
    let graph = FlowGraph::new();
    assert!(graph.nodes().is_empty());
    assert!(graph.edges().is_empty());
}

#[test]
fn test_flow_graph_add_node() {
    let mut graph = FlowGraph::new();
    let node = GraphNode::Factory(FactoryId::new(0, 0));
    graph.add_node(node);
    assert_eq!(graph.nodes().len(), 1);
}

#[test]
fn test_flow_graph_add_node_duplicate() {
    let mut graph = FlowGraph::new();
    let node = GraphNode::Factory(FactoryId::new(0, 0));
    graph.add_node(node);
    graph.add_node(node); // Add again
    assert_eq!(graph.nodes().len(), 1); // Should still be 1 (deduplicated)
}

#[test]
fn test_flow_graph_add_edge() {
    let mut graph = FlowGraph::new();
    let from = GraphNode::Factory(FactoryId::new(0, 0));
    let to = GraphNode::Storage(StorageId::new(0, 0));

    graph.add_edge(FlowEdge {
        belt: BeltId::new(0, 0),
        from,
        to,
        throughput_capacity: ThroughputRate::items_per_tick(5),
    });

    assert_eq!(graph.edges().len(), 1);
}

#[test]
fn test_flow_graph_set_production() {
    let mut graph = FlowGraph::new();
    let node = GraphNode::Factory(FactoryId::new(0, 0));
    graph.add_node(node);

    graph.set_production(node, 1, ThroughputRate::new(10, 5));

    let production = graph.production(node).unwrap();
    assert_eq!(production.get(&1), Some(&ThroughputRate::new(10, 5)));
}

#[test]
fn test_flow_graph_set_consumption() {
    let mut graph = FlowGraph::new();
    let node = GraphNode::Factory(FactoryId::new(0, 0));
    graph.add_node(node);

    graph.set_consumption(node, 2, ThroughputRate::new(5, 10));

    let consumption = graph.consumption(node).unwrap();
    assert_eq!(consumption.get(&2), Some(&ThroughputRate::new(5, 10)));
}

#[test]
fn test_flow_graph_outgoing_edges() {
    let mut graph = FlowGraph::new();
    let from = GraphNode::Factory(FactoryId::new(0, 0));
    let to1 = GraphNode::Storage(StorageId::new(0, 0));
    let to2 = GraphNode::Storage(StorageId::new(1, 0));

    graph.add_edge(FlowEdge {
        belt: BeltId::new(0, 0),
        from,
        to: to1,
        throughput_capacity: ThroughputRate::items_per_tick(5),
    });

    graph.add_edge(FlowEdge {
        belt: BeltId::new(1, 0),
        from,
        to: to2,
        throughput_capacity: ThroughputRate::items_per_tick(5),
    });

    let outgoing: Vec<_> = graph.outgoing_edges(from).collect();
    assert_eq!(outgoing.len(), 2);
}

#[test]
fn test_flow_graph_incoming_edges() {
    let mut graph = FlowGraph::new();
    let from1 = GraphNode::Factory(FactoryId::new(0, 0));
    let from2 = GraphNode::Factory(FactoryId::new(1, 0));
    let to = GraphNode::Storage(StorageId::new(0, 0));

    graph.add_edge(FlowEdge {
        belt: BeltId::new(0, 0),
        from: from1,
        to,
        throughput_capacity: ThroughputRate::items_per_tick(5),
    });

    graph.add_edge(FlowEdge {
        belt: BeltId::new(1, 0),
        from: from2,
        to,
        throughput_capacity: ThroughputRate::items_per_tick(5),
    });

    let incoming: Vec<_> = graph.incoming_edges(to).collect();
    assert_eq!(incoming.len(), 2);
}

#[test]
fn test_flow_graph_nodes_with_inputs() {
    let mut graph = FlowGraph::new();
    let from = GraphNode::Factory(FactoryId::new(0, 0));
    let to = GraphNode::Storage(StorageId::new(0, 0));

    graph.add_edge(FlowEdge {
        belt: BeltId::new(0, 0),
        from,
        to,
        throughput_capacity: ThroughputRate::items_per_tick(5),
    });

    let nodes_with_inputs = graph.nodes_with_inputs();
    assert!(nodes_with_inputs.contains(&to));
    assert!(!nodes_with_inputs.contains(&from));
}

#[test]
fn test_flow_graph_nodes_with_outputs() {
    let mut graph = FlowGraph::new();
    let from = GraphNode::Factory(FactoryId::new(0, 0));
    let to = GraphNode::Storage(StorageId::new(0, 0));

    graph.add_edge(FlowEdge {
        belt: BeltId::new(0, 0),
        from,
        to,
        throughput_capacity: ThroughputRate::items_per_tick(5),
    });

    let nodes_with_outputs = graph.nodes_with_outputs();
    assert!(nodes_with_outputs.contains(&from));
    assert!(!nodes_with_outputs.contains(&to));
}

#[test]
fn test_flow_graph_source_nodes() {
    let mut graph = FlowGraph::new();
    let factory1 = GraphNode::Factory(FactoryId::new(0, 0));
    let factory2 = GraphNode::Factory(FactoryId::new(1, 0));
    let storage = GraphNode::Storage(StorageId::new(0, 0));

    graph.add_node(factory1);
    graph.add_node(factory2);
    graph.add_node(storage);

    // storage -> factory1 (factory1 has an input, so not a source)
    graph.add_edge(FlowEdge {
        belt: BeltId::new(0, 0),
        from: storage,
        to: factory1,
        throughput_capacity: ThroughputRate::items_per_tick(5),
    });

    // Both factory2 and storage have no incoming edges, so both are sources
    let sources = graph.source_nodes();
    assert_eq!(sources.len(), 2);
    // factory2 and storage should both be sources
}

#[test]
fn test_flow_graph_dest_nodes() {
    let mut graph = FlowGraph::new();
    let factory = GraphNode::Factory(FactoryId::new(0, 0));
    let storage1 = GraphNode::Storage(StorageId::new(0, 0));
    let storage2 = GraphNode::Storage(StorageId::new(1, 0));

    graph.add_node(factory);
    graph.add_node(storage1);
    graph.add_node(storage2);

    // factory -> storage1 (storage1 is a dest)
    graph.add_edge(FlowEdge {
        belt: BeltId::new(0, 0),
        from: factory,
        to: storage1,
        throughput_capacity: ThroughputRate::items_per_tick(5),
    });

    // storage2 has no outgoing edges, so it's also a dest
    let dests = graph.dest_nodes();
    assert_eq!(dests.len(), 2);
}

#[test]
fn test_flow_graph_source_nodes_excludes_routers() {
    let mut graph = FlowGraph::new();
    let router = GraphNode::Router(RouterId::new(0, 0));
    let factory = GraphNode::Factory(FactoryId::new(0, 0));

    graph.add_node(router);
    graph.add_node(factory);

    // Router with no inputs should not appear in source_nodes
    let sources = graph.source_nodes();
    assert_eq!(sources.len(), 1);
    // Only factory should be in sources (not router)
}

#[test]
fn test_flow_graph_compute_cycle_sccs_no_cycles() {
    let mut graph = FlowGraph::new();
    let factory1 = GraphNode::Factory(FactoryId::new(0, 0));
    let factory2 = GraphNode::Factory(FactoryId::new(1, 0));

    graph.add_node(factory1);
    graph.add_node(factory2);

    // Linear chain (no cycle)
    graph.add_edge(FlowEdge {
        belt: BeltId::new(0, 0),
        from: factory1,
        to: factory2,
        throughput_capacity: ThroughputRate::items_per_tick(5),
    });

    let cycles = graph.compute_cycle_sccs();
    assert_eq!(cycles.len(), 0);
}

#[test]
fn test_flow_graph_compute_cycle_sccs_with_cycle() {
    let mut graph = FlowGraph::new();
    let factory1 = GraphNode::Factory(FactoryId::new(0, 0));
    let factory2 = GraphNode::Factory(FactoryId::new(1, 0));

    graph.add_node(factory1);
    graph.add_node(factory2);

    // Create a cycle: factory1 -> factory2 -> factory1
    graph.add_edge(FlowEdge {
        belt: BeltId::new(0, 0),
        from: factory1,
        to: factory2,
        throughput_capacity: ThroughputRate::items_per_tick(5),
    });

    graph.add_edge(FlowEdge {
        belt: BeltId::new(1, 0),
        from: factory2,
        to: factory1,
        throughput_capacity: ThroughputRate::items_per_tick(5),
    });

    let cycles = graph.compute_cycle_sccs();
    assert_eq!(cycles.len(), 1);
    assert_eq!(cycles[0].len(), 2);
}

#[test]
fn test_flow_graph_compute_cycle_sccs_self_loop() {
    let mut graph = FlowGraph::new();
    let factory = GraphNode::Factory(FactoryId::new(0, 0));

    graph.add_node(factory);

    // Self-loop
    graph.add_edge(FlowEdge {
        belt: BeltId::new(0, 0),
        from: factory,
        to: factory,
        throughput_capacity: ThroughputRate::items_per_tick(5),
    });

    let cycles = graph.compute_cycle_sccs();
    assert_eq!(cycles.len(), 1);
    assert_eq!(cycles[0].len(), 1);
}

#[test]
fn test_flow_graph_compute_cycle_sccs_empty_graph() {
    let graph = FlowGraph::new();
    let cycles = graph.compute_cycle_sccs();
    assert_eq!(cycles.len(), 0);
}

// =============================================================================
// Throughput Validation Tests
// =============================================================================

#[test]
fn test_validate_belt_throughput_insufficient() {
    let mut graph = FlowGraph::new();
    let factory = GraphNode::Factory(FactoryId::new(0, 0));
    let storage = GraphNode::Storage(StorageId::new(0, 0));

    graph.add_node(factory);
    graph.add_node(storage);

    // Factory produces 10 items/tick
    graph.set_production(factory, 1, ThroughputRate::items_per_tick(10));

    // Belt can only handle 5 items/tick
    let belt_id = BeltId::new(0, 0);
    graph.add_edge(FlowEdge {
        belt: belt_id,
        from: factory,
        to: storage,
        throughput_capacity: ThroughputRate::items_per_tick(5),
    });

    let errors = graph.validate_belt_throughput();
    assert_eq!(errors.len(), 1);

    if let ValidationError::BeltSpeedInsufficient {
        belt,
        required,
        capacity,
    } = &errors[0]
    {
        assert_eq!(*belt, belt_id);
        assert_eq!(required.items, 10);
        assert_eq!(capacity.items, 5);
    } else {
        panic!("Expected BeltSpeedInsufficient error");
    }
}

#[test]
fn test_validate_router_throughput_bottleneck() {
    let mut graph = FlowGraph::new();
    let factory = GraphNode::Factory(FactoryId::new(0, 0));
    let router = GraphNode::Router(RouterId::new(0, 0));
    let storage = GraphNode::Storage(StorageId::new(0, 0));

    graph.add_node(factory);
    graph.add_node(router);
    graph.add_node(storage);

    // Factory produces 10 items/tick
    graph.set_production(factory, 1, ThroughputRate::items_per_tick(10));

    // Input belt to router: 10 items/tick
    graph.add_edge(FlowEdge {
        belt: BeltId::new(0, 0),
        from: factory,
        to: router,
        throughput_capacity: ThroughputRate::items_per_tick(10),
    });

    // Output belt from router: only 5 items/tick (bottleneck!)
    graph.add_edge(FlowEdge {
        belt: BeltId::new(1, 0),
        from: router,
        to: storage,
        throughput_capacity: ThroughputRate::items_per_tick(5),
    });

    let errors = graph.validate_router_throughput();
    assert_eq!(errors.len(), 1);

    if let ValidationError::RouterBottleneck {
        router: router_id,
        input_capacity: _,
        output_capacity,
        required_throughput: _,
    } = &errors[0]
    {
        assert_eq!(router_id.index, 0);
        assert_eq!(output_capacity.items, 5);
    } else {
        panic!("Expected RouterBottleneck error");
    }
}

#[test]
fn test_validate_production_balance_deficit() {
    let mut graph = FlowGraph::new();
    let factory1 = GraphNode::Factory(FactoryId::new(0, 0));
    let factory2 = GraphNode::Factory(FactoryId::new(1, 0));

    graph.add_node(factory1);
    graph.add_node(factory2);

    // factory1 produces 5 items/tick of type 1
    graph.set_production(factory1, 1, ThroughputRate::items_per_tick(5));

    // factory2 consumes 10 items/tick of type 1 (deficit!)
    graph.set_consumption(factory2, 1, ThroughputRate::items_per_tick(10));

    // Connect them
    graph.add_edge(FlowEdge {
        belt: BeltId::new(0, 0),
        from: factory1,
        to: factory2,
        throughput_capacity: ThroughputRate::items_per_tick(10),
    });

    let errors = graph.validate_production_balance();
    assert_eq!(errors.len(), 1);

    if let ValidationError::ProductionDeficit {
        consumer: _,
        item_type,
        required,
        available,
    } = &errors[0]
    {
        assert_eq!(*item_type, 1);
        assert_eq!(required.items, 10);
        assert_eq!(available.items, 5);
    } else {
        panic!("Expected ProductionDeficit error");
    }
}

#[test]
fn test_validate_throughput_all_checks() {
    let mut graph = FlowGraph::new();
    let factory = GraphNode::Factory(FactoryId::new(0, 0));
    let storage = GraphNode::Storage(StorageId::new(0, 0));

    graph.add_node(factory);
    graph.add_node(storage);

    // Factory produces 10 items/tick
    graph.set_production(factory, 1, ThroughputRate::items_per_tick(10));

    // Belt can only handle 5 items/tick (error)
    graph.add_edge(FlowEdge {
        belt: BeltId::new(0, 0),
        from: factory,
        to: storage,
        throughput_capacity: ThroughputRate::items_per_tick(5),
    });

    let errors = validate_throughput(&graph);
    assert!(!errors.is_empty());
}

// =============================================================================
// ValidationResult Tests
// =============================================================================

#[test]
fn test_validation_result_new() {
    let result = ValidationResult::new();
    assert!(!result.is_valid);
    assert!(result.errors.is_empty());
    assert!(result.warnings.is_empty());
}

#[test]
fn test_validation_result_default() {
    let result = ValidationResult::default();
    assert!(!result.is_valid);
}

// =============================================================================
// Compilation Eligibility Tests (using minimal segment)
// =============================================================================

fn minimal_segment() -> Segment {
    Segment::new(
        vec![],
        Default::default(),
        Default::default(),
        vec![],
        Default::default(),
        vec![],
    )
}

#[test]
fn test_validate_compilation_eligibility_empty_segment() {
    let segment = minimal_segment();
    let (registry, _) = SlotLimitConfigRegistry::with_unlimited();
    let result = validate_compilation_eligibility(&segment, &registry);

    // Empty segment should be eligible
    assert!(result.is_eligible);
    assert!(result.errors.is_empty());
}

// =============================================================================
// Compute LCM Cycle Tests
// =============================================================================

#[test]
fn test_compute_lcm_cycle_single_value() {
    let lcm_result = factory_core::world::validation::compute_lcm_cycle(vec![10].into_iter());
    assert_eq!(lcm_result, 10);
}

#[test]
fn test_compute_lcm_cycle_multiple_values() {
    let lcm_result = factory_core::world::validation::compute_lcm_cycle(vec![4, 6, 8].into_iter());
    assert_eq!(lcm_result, 24);
}

#[test]
fn test_compute_lcm_cycle_empty() {
    let lcm_result = factory_core::world::validation::compute_lcm_cycle(std::iter::empty::<u64>());
    assert_eq!(lcm_result, 1);
}

#[test]
fn test_compute_lcm_cycle_with_zero() {
    let lcm_result = factory_core::world::validation::compute_lcm_cycle(vec![0, 10].into_iter());
    assert_eq!(lcm_result, 10); // Zero should be skipped
}
