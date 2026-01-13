# Power API Analysis

Analysis based on creating the `simple_powered_pipeline` example in factory-client.

## What Works Well

The power API is complete and well-designed. Here's what's available:

### 1. Power Network Management (via World)

```rust
// Create and add power network
let mut network = PowerNetwork::new();
network.add_constant_generator(200); // 200 J/tick
let network_id = world.add_power_network(network);

// Query network status
let satisfaction = world.power_satisfaction(network_id); // 0-1024 (1024 = 100%)
```

### 2. Power Node Graph API (Spatial Power Grid)

The full power node graph API is exposed through World:

```rust
// Create power nodes
let node_a = world.add_power_node();
let node_b = world.add_power_node();

// Connect nodes (merges networks if different)
let result = world.connect_power_nodes(node_a, node_b)?;
// Returns: ConnectionResult { resulting_network, absorbed_network }

// Disconnect nodes (may split network)
let result = world.disconnect_power_nodes(node_a, node_b)?;
// Returns: DisconnectionResult { network_a, network_b }

// Attach entities to nodes
world.attach_to_power_node(PoweredEntityId::Factory(factory_id), node_a)?;

// Query topology
let network_id = world.network_for_node(node_a);
let network_id = world.network_for_entity(PoweredEntityId::Factory(factory_id));
let nodes = world.nodes_in_network(network_id);
let entities = world.entities_on_node(node_a);

// Remove nodes
world.remove_power_node(node_a)?;
```

### 3. Factory Power Configuration

Two approaches for powering factories:

**Approach 1: Direct network attachment** (simpler, used in the example)
```rust
FactoryBuilder::processor(inputs, outputs, cycle_ticks)
    .with_power(energy_per_tick, network_id)
```

**Approach 2: Power node attachment** (spatial grid approach)
```rust
// When creating factory via World mutation API:
FactoryConfig {
    energy_per_tick: 50,
    power_node_id: Some(node_id), // Preferred
    network_id: None,              // Deprecated
    // ... other fields
}
```

### 4. Client Integration

Client exposes World methods cleanly:

```rust
let mut client = Client::new_offline();

// Add power network
let network_id = client.world_mut().add_power_network(network);

// Query power status
let satisfaction = client.world().power_satisfaction(network_id);

// Use power node API
let node = client.world_mut().add_power_node();
client.world_mut().connect_power_nodes(node_a, node_b)?;
```

## API Gaps / Enhancement Opportunities

### 1. ✅ No Convenience Methods for Power Network Stats (ADDRESSED)

**Status:** Implemented in phase 2.

Added three essential World methods:
```rust
impl World {
    pub fn production(&self, network_id: PowerNetworkId) -> Option<Power>;
    pub fn consumption(&self, network_id: PowerNetworkId) -> Option<Power>;
    pub fn capacity(&self, network_id: PowerNetworkId) -> Option<Power>;
}
```

These cover the essential use cases without exposing internal Arc<RwLock<>> access. Fine-grained stats (generator counts, constant vs fuel breakdown) were deemed unnecessary for initial release and deferred as future features.

### 2. ✅ Power Node Graph Not Exposed in SegmentBuilder (ADDRESSED)

**Status:** Implemented in phase 2.

Added `with_power_node()` method to FactoryBuilder:
```rust
impl FactoryBuilder {
    pub fn with_power_node(mut self, energy_per_tick: Energy, node_id: PowerNodeId) -> Self;
}
```

Usage:
```rust
.factory(FactoryBuilder::processor(...).with_power_node(50, node_id))
```

The method is backward compatible with existing `with_power()`. When both are used, `power_node_id` takes precedence.

### 3. ⏸️ No Way to Query Which Factories Are on a Network (DEFERRED)

**Status:** Deferred as future feature.

Given a `PowerNetworkId`, you can find nodes via:
```rust
let nodes = world.nodes_in_network(network_id);
for node in nodes {
    let entities = world.entities_on_node(node);
    // Extract factories from PoweredEntityId
}
```

But there's no direct way to query all factories consuming from a network without iterating through all segments.

**Reason for deferral:** This is a less common operation that would require iterating all segments. Can be implemented manually if needed. Will revisit if there's strong demand.

### 4. ✅ Power Network Mutation After Creation (ADDRESSED)

**Status:** Implemented in phase 2.

Added World methods for mutating power networks:
```rust
impl World {
    pub fn add_constant_generator(&mut self, network_id: PowerNetworkId, output: Power) -> Option<()>;
    pub fn remove_constant_generator(&mut self, network_id: PowerNetworkId, output: Power) -> Option<bool>;
}
```

Note: Returns `Option` instead of `Result` - `None` indicates network doesn't exist, `Some(false)` for remove indicates generator not found.

### 5. ⚠️ Documentation: Power Node vs Direct Network Attachment (PARTIALLY ADDRESSED)

**Status:** Inline documentation added, comprehensive guide still needed.

Added inline documentation to `with_power_node()` method explaining it's the preferred approach for spatial power grids.

**Still needed:**
- Comprehensive guide in main documentation explaining when to use each approach
- Examples showing both patterns
- Explanation that game layer decides spatial logic (3D distance, 2D grid, hex, etc.)

**Current understanding:**
- **Direct network attachment (`with_power`):** Simpler, factory always on network regardless of spatial position. Good for tests and abstract scenarios.
- **Power node attachment (`with_power_node`):** Spatial grid approach, factories connect to nearby nodes, networks can merge/split based on connectivity. Preferred for game layer.

## Summary

The power API is **functionally complete**. All the core abstractions work well:

✅ Power networks with satisfaction ratios
✅ Power node graph for spatial grids
✅ Constant and fuel generators
✅ Network merging/splitting on connect/disconnect
✅ Clean integration with World and Client

**Phase 2 Improvements (COMPLETED):**
✅ World convenience methods for querying network stats (`production`, `consumption`, `capacity`)
✅ FactoryBuilder support for power nodes (`with_power_node`)
✅ World methods for mutating networks after creation (`add_constant_generator`, `remove_constant_generator`)

**Remaining gaps:**
⏸️ Query factories on network - Deferred (less common operation)
⚠️ Comprehensive documentation guide - Inline docs added, full guide still needed

The API is now production-ready with good ergonomics for common use cases.
