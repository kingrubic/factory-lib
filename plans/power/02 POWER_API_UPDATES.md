# Power API Updates

This document summarizes the enhancements made to the power API based on the gaps identified in POWER_API_ANALYSIS.md.

## Changes Made

### 1. World Power Network Query Methods

Added essential convenience methods to World for querying power network statistics without accessing internal Arc<RwLock<>> directly:

```rust
impl World {
    /// Returns the current power production for a network (constant + online fuel).
    pub fn production(&self, network_id: PowerNetworkId) -> Option<Power>;

    /// Returns the total power consumption for a network.
    pub fn consumption(&self, network_id: PowerNetworkId) -> Option<Power>;

    /// Returns the theoretical maximum capacity for a network (constant + theoretical fuel).
    pub fn capacity(&self, network_id: PowerNetworkId) -> Option<Power>;
}
```

These three methods cover the essential use cases:
- **production**: Current actual production (what's being generated right now)
- **consumption**: Total consumption (what's being used)
- **capacity**: Maximum theoretical capacity (what could be generated if all fuel generators were online)

Fine-grained statistics (generator counts, constant vs fuel breakdown) are deferred as future features.

### 2. World Power Network Mutation Methods

Added methods to mutate power networks after creation:

```rust
impl World {
    /// Adds a constant generator to a power network.
    /// Returns `None` if the network doesn't exist.
    pub fn add_constant_generator(
        &mut self,
        network_id: PowerNetworkId,
        output_per_tick: Power,
    ) -> Option<()>;

    /// Removes a constant generator from a power network.
    /// Returns `None` if the network doesn't exist, or `Some(false)` if no
    /// generator exists at this capacity tier.
    pub fn remove_constant_generator(
        &mut self,
        network_id: PowerNetworkId,
        output_per_tick: Power,
    ) -> Option<bool>;
}
```

### 3. FactoryBuilder Power Node Support

Added `with_power_node` method to FactoryBuilder for spatial power grid support:

```rust
impl FactoryBuilder {
    /// Adds power requirements to this factory via a power node.
    ///
    /// This is the preferred method for spatial power grids. The factory will
    /// attach to the specified power node and consume energy from whatever
    /// network the node belongs to.
    pub fn with_power_node(mut self, energy_per_tick: Energy, node_id: PowerNodeId) -> Self;
}
```

**Updated FactoryBuilder struct:**
- Added `power_node_id: Option<PowerNodeId>` field
- Added `energy_per_tick: Energy` field (used when power_node_id is set)
- Updated `to_config()` to prioritize power_node_id energy over legacy power spec
- Updated `to_mutation_spec()` to include power_node_id field

**Usage example:**
```rust
FactoryBuilder::processor(inputs, outputs, cycle_ticks)
    .with_power_node(50, node_id) // Preferred for spatial grids

// Legacy approach still works:
FactoryBuilder::processor(inputs, outputs, cycle_ticks)
    .with_power(50, network_id)
```

## Tests Added

Added comprehensive tests in `factory-core/src/world/orchestrator.rs`:

1. **`world_power_network_query_methods`** - Tests the three essential query methods (production, consumption, capacity)
2. **`world_add_remove_constant_generator`** - Tests generator mutation methods
3. **`factory_builder_with_power_node`** - Tests FactoryBuilder.with_power_node()
4. **`factory_builder_power_node_overrides_legacy_power`** - Tests precedence when both power methods are used

All tests pass (506/506 in factory-core).

## API Status

### ✅ Fully Addressed

1. **Power network stats queries** - Complete set of World methods added
2. **Power network mutation** - add/remove constant generators via World
3. **FactoryBuilder power node support** - with_power_node() method added

### ⚠️ Partially Addressed

4. **Power node vs network documentation** - Added inline docs to with_power_node(), but comprehensive guide still needed in main documentation

### ❌ Not Addressed (Deferred)

5. **Query factories on network** - Not implemented (would require iterating all segments)
   - Reason: This is a less common operation and can be done manually if needed
   - Future: Could add if there's strong demand

## Breaking Changes

None. All changes are additive and backward compatible.

- Legacy `with_power()` method still works
- New `with_power_node()` method provides preferred approach for spatial grids
- When both are used, `power_node_id` takes precedence for energy consumption

## Migration Guide

No migration required. Existing code continues to work unchanged.

For new code using spatial power grids:

```rust
// Old approach (still works, but not recommended for spatial grids):
let builder = FactoryBuilder::processor(inputs, outputs, cycle)
    .with_power(50, network_id);

// New approach (preferred for spatial power grids):
let node = world.add_power_node();
let builder = FactoryBuilder::processor(inputs, outputs, cycle)
    .with_power_node(50, node);
```

## Summary

The power API is now more ergonomic with World-level convenience methods for common operations. Users no longer need to access internal `Arc<RwLock<PowerNetwork>>` fields directly for queries or mutations.

The addition of `with_power_node()` to FactoryBuilder makes spatial power grids easier to work with while maintaining backward compatibility with the legacy network-based approach.
