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

### 1. No Convenience Methods for Power Network Stats

Currently available:
- `power_satisfaction(network_id)` - returns 0-1024

Missing convenience methods (users must access network directly):
```rust
// What you want:
let production = world.total_power_production(network_id);
let consumption = world.total_power_consumption(network_id);

// What you have to do:
let network = world.power_networks.get(&network_id).unwrap(); // private field!
let production = network.read().unwrap().total_production();
let consumption = network.read().unwrap().total_consumption();
```

**Recommendation:** Add these World methods:
```rust
impl World {
    pub fn total_power_production(&self, network_id: PowerNetworkId) -> Option<Power>;
    pub fn total_power_consumption(&self, network_id: PowerNetworkId) -> Option<Power>;
    pub fn constant_generator_count(&self, network_id: PowerNetworkId) -> Option<usize>;
    pub fn fuel_generator_count(&self, network_id: PowerNetworkId) -> Option<usize>;
}
```

### 2. Power Node Graph Not Exposed in SegmentBuilder

When using `SegmentBuilder`, you can specify `network_id` but not `power_node_id`:

```rust
// This works:
.factory(FactoryBuilder::processor(...).with_power(50, network_id))

// This doesn't exist:
.factory(FactoryBuilder::processor(...).with_power_node(50, node_id))
```

**Recommendation:** Add to FactoryBuilder:
```rust
impl FactoryBuilder {
    pub fn with_power_node(mut self, energy_per_tick: Energy, node_id: PowerNodeId) -> Self;
}
```

### 3. No Way to Query Which Factories Are on a Network

Given a `PowerNetworkId`, you can find nodes via:
```rust
let nodes = world.nodes_in_network(network_id);
for node in nodes {
    let entities = world.entities_on_node(node);
    // Extract factories from PoweredEntityId
}
```

But there's no direct way to query all factories consuming from a network without iterating through all segments.

**Recommendation:** Consider adding:
```rust
impl World {
    pub fn factories_on_network(&self, network_id: PowerNetworkId) -> Vec<FactoryId>;
}
```

### 4. Power Network Mutation After Creation

PowerNetwork has methods like `add_constant_generator()` and `remove_constant_generator()`, but they require `&mut self`. After adding a network to World, it's wrapped in `Arc<RwLock<>>`, so you need:

```rust
world.power_networks.get(&network_id)  // Field is private!
    .unwrap()
    .write()
    .unwrap()
    .add_constant_generator(100);
```

**Recommendation:** Add World methods for common mutations:
```rust
impl World {
    pub fn add_constant_generator(&mut self, network_id: PowerNetworkId, output: Power) -> Result<(), NetworkNotFound>;
    pub fn remove_constant_generator(&mut self, network_id: PowerNetworkId, output: Power) -> Result<bool, NetworkNotFound>;
}
```

### 5. Documentation: Power Node vs Direct Network Attachment

The two approaches for powering factories aren't well documented:
- When to use direct network attachment vs power nodes?
- What are the trade-offs?

**Current understanding:**
- **Direct network attachment:** Simpler, factory always on network regardless of spatial position
- **Power node attachment:** Spatial grid approach, factories connect to nearby nodes, networks can merge/split based on connectivity

**Recommendation:** Add documentation explaining:
1. Direct network attachment is for abstract/test scenarios
2. Power node graph is for spatial power grids (what game layer should use)
3. Game layer decides spatial logic (3D distance, 2D grid, hex, etc.)

## Summary

The power API is **functionally complete**. All the core abstractions work well:

✅ Power networks with satisfaction ratios
✅ Power node graph for spatial grids
✅ Constant and fuel generators
✅ Network merging/splitting on connect/disconnect
✅ Clean integration with World and Client

The gaps are mostly **convenience/ergonomics**:
- Missing World convenience methods for querying network stats (must access internal Arc<RwLock<>> directly)
- No SegmentBuilder support for power nodes (only direct network attachment)
- No World methods for mutating networks after creation

These are minor quality-of-life improvements, not blocking issues. The example demonstrates that the API is usable as-is.
