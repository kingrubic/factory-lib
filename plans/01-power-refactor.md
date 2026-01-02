# Step 1: Power System Refactor

## Goal
Make fuel generators a variant of factories that can produce power while running. They consume fuel as inputs, produce power during cycles, and can emit waste products as outputs.

## Design Decision

**Fuel generators are factories** with an optional power generation mode. This reuses all existing factory infrastructure:
- Cycle-based execution
- Wake/sleep lazy evaluation
- Input/output connections
- Topological scheduling

The only special behavior is online/offline power capacity reporting when cycles start/stop.

## Key Concepts

| Concept | Description |
|---------|-------------|
| Power-generating factory | Factory with `power_output_per_tick: Some(watts)` in config |
| Online | Currently mid-cycle, contributing capacity to network |
| Offline | Not in a cycle (no fuel, waiting for inputs/outputs) |
| Capacity reporting | Atomic `fetch_add`/`fetch_sub` on network's `fuel_capacity` |

## Power Flow

```
1. POWER PHASE (start of tick):
   - Run constant generators
   - Read fuel_capacity atomic (Acquire) from each network
   - Calculate satisfaction ratios

2. SEGMENT PHASE:
   - Execute factories (including power-generating ones) in topological order
   - When a power-generating factory starts a cycle → report_online
   - When a power-generating factory ends cycle with no fuel → report_offline

3. Key: Power phase reads capacity set by PREVIOUS tick's segment phase
   (one-tick delay, same as before)
```

## Implementation Phases

### Phase 1: Add Power Generation Field
**File:** `crates/factory-core/src/production/factory.rs`

```rust
/// Immutable configuration data for a factory.
#[derive(Debug, Clone)]
pub struct FactoryConfig {
    pub input_requirements: Vec<ItemBatch>,
    pub output_products: Vec<ItemBatch>,
    pub energy_per_tick: Energy,
    pub network_id: Option<PowerNetworkId>,

    /// Power capacity contributed to network while running (Watts per tick).
    /// If Some, this factory generates power while mid-cycle.
    /// Uses the same network_id as power consumption.
    pub power_output_per_tick: Option<Power>,  // NEW
}
```

No separate `PowerGenerationConfig` struct needed - just one optional field.

### Phase 2: Add Online Tracking to FactoryArrays
**File:** `crates/factory-core/src/production/factory.rs`

```rust
pub struct FactoryArrays {
    // ... existing fields ...

    // === POWER GENERATION TRACKING ===
    /// Whether factory is currently producing power (mid-cycle with power_generation config).
    /// Only meaningful for factories with power_generation.is_some().
    is_online: Vec<bool>,
}
```

Update `add()`, `add_with_state()`, `remove()` to handle the new field:
- `add()`: push `false` (starts offline until first cycle)
- `add_with_state()`: accept `is_online` parameter for deserialization
- `remove()`: if factory was online, call `report_offline` on network

### Phase 3: Update run_lazy for Power Generation
**File:** `crates/factory-core/src/production/factory.rs`

Modify `run_lazy` signature to accept network reference:

```rust
pub fn run_lazy(
    &mut self,
    id: FactoryId,
    current_tick: Ticks,
    satisfaction: u64,
    network_power_delivered: u64,
    wake_queue: &mut WakeQueue,
    upstream_targets: &[ComponentId],
    downstream_targets: &[ComponentId],
    networks: &[PowerNetwork],  // NEW: for atomic capacity updates
) -> bool
```

Add online/offline transitions at cycle boundaries:

```rust
// At cycle START (after consuming inputs):
if let Some(power_output) = config.power_output_per_tick {
    if let Some(network_id) = config.network_id {
        let idx = id.idx();
        if !self.is_online[idx] {
            self.is_online[idx] = true;
            networks[network_id.0].report_fuel_online(power_output);
        }
    }
}

// When going IDLE (no fuel for next cycle):
if let Some(power_output) = config.power_output_per_tick {
    if let Some(network_id) = config.network_id {
        let idx = id.idx();
        if self.is_online[idx] {
            self.is_online[idx] = false;
            networks[network_id.0].report_fuel_offline(power_output);
        }
    }
}
```

**State machine for power-generating factories:**
```
OFFLINE (not in cycle)
  │
  │ has inputs + outputs space?
  ├─ No → stay OFFLINE (sleep until event)
  │
  └─ Yes → consume inputs, report_online, start cycle
           │
           ▼
      ONLINE (mid-cycle, contributing power)
           │
           │ cycle completes
           ▼
      emit outputs, check: can start next cycle?
           │
           ├─ Yes → consume inputs, stay ONLINE, start new cycle
           │
           └─ No → report_offline, go to OFFLINE
```

### Phase 4: Update PowerNetwork with Atomic Fuel Capacity
**File:** `crates/factory-core/src/power/network.rs`

```rust
use std::sync::atomic::{AtomicU64, Ordering};

pub struct PowerNetwork {
    /// SoA for constant generators.
    generators: GeneratorArrays,

    /// Fuel generator capacity, updated atomically by factories.
    /// Factories write with Release, power phase reads with Acquire.
    fuel_capacity: AtomicU64,

    // ... existing satisfaction tracking fields ...
}

impl PowerNetwork {
    /// Called by power-generating factories when they start a cycle.
    /// IMPORTANT: Takes &self (not &mut self) - atomics don't need mutable borrow.
    /// This allows multiple segments to update the same network concurrently.
    pub fn report_fuel_online(&self, capacity: Power) {
        self.fuel_capacity.fetch_add(capacity, Ordering::Release);
    }

    /// Called by power-generating factories when they go idle.
    /// IMPORTANT: Takes &self (not &mut self) for concurrent segment access.
    pub fn report_fuel_offline(&self, capacity: Power) {
        self.fuel_capacity.fetch_sub(capacity, Ordering::Release);
    }

    /// Total production capacity (constant + fuel).
    /// Called during power phase with Acquire ordering.
    pub fn total_production_with_fuel(&self) -> Power {
        let constant = self.total_production;  // From generate()
        let fuel = self.fuel_capacity.load(Ordering::Acquire);
        constant + fuel
    }
}
```

Update `recalculate_satisfaction` to use total production including fuel.

**Concurrency note:** The `networks: &[PowerNetwork]` parameter (shared reference) is intentional. Multiple segments may run in parallel on the same power network. Atomics allow concurrent updates without `&mut`.

### Phase 5: Update Remove to Handle Power Accounting
**File:** `crates/factory-core/src/production/factory.rs`

```rust
/// Removes a factory, marking it as a tombstone.
/// If factory was generating power, reports offline to network.
pub fn remove(&mut self, id: FactoryId, networks: &[PowerNetwork]) -> bool {
    if !self.is_valid(id) {
        return false;
    }
    let idx = id.idx();

    // If factory was online, subtract its capacity from network
    if self.is_online[idx] {
        let config = &self.configs[idx];
        if let (Some(power_output), Some(network_id)) =
            (config.power_output_per_tick, config.network_id)
        {
            networks[network_id.0].report_fuel_offline(power_output);
        }
        self.is_online[idx] = false;
    }

    // ... existing tombstone logic ...
    self.is_alive.clear_bit(idx);
    self.is_awake[idx] = false;
    self.wake_at_tick[idx] = None;
    self.dead_count += 1;
    self.free_list.push(id.index);
    true
}
```

### Phase 6: Update Segment Execution
**File:** `crates/factory-core/src/world/segment.rs`

Update factory execution to pass networks:

```rust
// In segment execution loop
match step {
    ExecutionStep::Node(GraphNode::Factory(id)) => {
        self.factory_arrays.run_lazy(
            id,
            current_tick,
            satisfaction,
            network_power_delivered,
            &mut self.wake_queue,
            &upstream_targets,
            &downstream_targets,
            networks,  // NEW
        );
    }
    // ... other cases ...
}
```

### Phase 7: Remove Fuel Generator Code from PowerNetwork
**File:** `crates/factory-core/src/power/generator.rs`

Strip all fuel generator fields and methods from `GeneratorArrays`. It becomes `ConstantGeneratorArrays` (or keep the name, just remove fuel code).

The existing fuel generator types in `factory-types` (`FuelGeneratorId`, etc.) can be removed or deprecated since we're not using a separate type.

## Files to Modify

| File | Changes |
|------|---------|
| `crates/factory-core/src/production/factory.rs` | Add `power_output_per_tick` to config, `is_online` field, update `run_lazy`, `remove` |
| `crates/factory-core/src/power/network.rs` | Add `fuel_capacity: AtomicU64`, `report_fuel_online/offline` methods |
| `crates/factory-core/src/power/generator.rs` | Remove all fuel generator code |
| `crates/factory-core/src/world/segment.rs` | Pass networks to factory execution |
| `crates/factory-types/src/lib.rs` | (optional) Remove `FuelGeneratorId` if not needed |

## Implementation Order

1. **Phase 1-2**: Add `power_output_per_tick` to config and `is_online` to FactoryArrays
2. **Phase 4**: Add atomic `fuel_capacity` to PowerNetwork
3. **Phase 3**: Update `run_lazy` with online/offline transitions
4. **Phase 5**: Update `remove` with power accounting
5. **Phase 6**: Update segment execution to pass networks
6. **Phase 7**: Clean up old fuel generator code

## Benefits of This Approach

1. **No new component type** - fuel generators are just factories
2. **Full reuse of factory infrastructure** - cycles, wake/sleep, connections, scheduling
3. **Waste product support** - output connections work normally
4. **Simpler codebase** - one SoA type instead of two
5. **Same graph integration** - factories already have full graph support

## Design Notes

**Why not a separate FuelGeneratorArrays?**
- 95% of the code would be duplicated from FactoryArrays
- Fuel generators need outputs (waste products), so they're not sink-only
- The only special behavior is 2 lines of online/offline atomic updates

**Why one field instead of a struct?**
- Power generation uses the same `network_id` as power consumption
- Only need `max_output_per_tick` - no other config
- `power_output_per_tick: Option<Power>` is simpler than a nested struct

**Online/Offline timing:**
- Online: At cycle START, after consuming inputs (resources locked in)
- Offline: When cycle ends AND no inputs for next cycle
- This matches the factory consumption model exactly

**Deserialization:**
- `add_with_state` needs `is_online: bool` parameter
- If factory is deserialized mid-cycle with power generation, it should be online
