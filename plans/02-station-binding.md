# Step 2: Drone Station Binding Revisit

## Goal
Simplify station creation API: single-step creation on a segment with configurable slots.

## Current State

Stations currently use a multi-step flow:
- `World::add_station(config, coords, network_id)` - creates station with pre-configured slots
- `World::bind_station_to_segment(station_id, segment_id)` - binds to segment
- `World::set_station_power_network(station_id, power_network_id)` - sets power

Slots are configured at creation time with item types locked in.

## New Design

### Station Creation API

```rust
/// Globally unique slot identifier (includes station reference).
pub struct GlobalSlotId {
    pub station_id: StationId,
    pub slot_index: u32,
}

/// Creates a station on a segment with unconfigured slots.
/// Returns globally unique slot IDs for subsequent configuration.
fn create_station(
    &mut self,
    segment_id: SegmentId,
    slot_count: usize,
    network_id: DroneNetworkId,
    coordinates: Coordinates,
    // ... other station params (drones, energy, etc.)
) -> Vec<GlobalSlotId>;
```

- Station is immediately bound to the segment (no separate bind step)
- All slots are on the same segment by construction
- Slots start unconfigured (no item filter, disabled mode)
- Returns globally unique slot IDs (self-contained, no need to track station ID separately)

### Power Network API (unchanged)

```rust
fn set_station_power_network(
    &mut self,
    station_id: StationId,
    power_network_id: PowerNetworkId,
);
```

### Slot Configuration API

```rust
/// Result of configuring a slot when items were already present.
pub struct DisplacedItems {
    pub item_type: ItemType,
    pub count: u32,
}

/// Configures a station slot for supply or demand.
///
/// Effects:
/// - Sets the item filter (slot will reject items that don't match)
/// - Sets the mode (supply/demand)
/// - Wakes connected belts to allow item flow
/// - If changing filter with items present, returns displaced items
fn configure_slot(
    &mut self,
    slot_id: GlobalSlotId,
    config: SlotConfiguration,
) -> Option<DisplacedItems>;

pub struct SlotConfiguration {
    pub item_type: ItemType,
    pub mode: SlotMode,  // Supply { push_enabled } | Demand | Disabled
    pub capacity: u32,
    pub min_batch_size: u32,
}
```

### Unconfigured Slot Behavior

An unconfigured slot:
- Has `mode: SlotMode::Disabled`
- Has `item_type: None` (or a sentinel value like `ItemType::MAX`)
- Rejects all items (filter rejects everything when unconfigured)
- Does not participate in drone logistics

### Configuration Side Effects

When `configure_slot` is called:

1. **Set filter**: Slot accepts only the configured item type
2. **Set mode**: Supply or Demand (or Disabled to unconfigure)
3. **Wake connected belts**:
   - If slot has output connection → wake downstream belt (items can flow out)
   - If slot has input connection → wake upstream belt (items can flow in)
4. **Handle displaced items**: If slot had items with a different `item_type`:
   - Return `DisplacedItems { item_type, count }`
   - Clear the slot's item count
   - Caller is responsible for handling displaced items (e.g., spawn them somewhere)

### Wake Events

The configuration should emit wake events:
- `WakeEvent::SpaceAvailable` if newly configured as demand slot
- `WakeEvent::ItemsArrived` if newly configured as supply slot with items

## Type Changes

### GlobalSlotId (new, in factory-types)

```rust
/// Globally unique identifier for a station slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct GlobalSlotId {
    pub station_id: StationId,
    pub slot_index: u32,
}
```

### StationSlotConfig

```rust
pub struct StationSlotConfig {
    /// Item type filter. None = unconfigured (rejects all items).
    pub item_type: Option<ItemType>,
    /// Maximum capacity.
    pub capacity: u32,
    /// Mode: supply, demand, or disabled.
    pub mode: SlotMode,
    /// Minimum batch size before shipping.
    pub min_batch_size: u32,
    /// Belt connections (set when connecting belts).
    pub input_connection: Option<BufferedInputConnection>,
    pub output_connection: Option<BufferedOutputConnection>,
}
```

### New Constructor

```rust
impl StationSlotConfig {
    /// Creates an unconfigured slot.
    pub fn unconfigured(capacity: u32) -> Self {
        Self {
            item_type: None,
            capacity,
            mode: SlotMode::Disabled,
            min_batch_size: 1,
            input_connection: None,
            output_connection: None,
        }
    }
}
```

## Invariants

1. **All slots on same segment**: Enforced by construction (single create call)
2. **Filter enforcement**: Slots reject items that don't match their filter
3. **Unconfigured slots are inert**: No item acceptance, no drone logistics
4. **Configuration is idempotent for same item_type**: Re-configuring with same type is a no-op for items

## Files to Modify

| File | Changes |
|------|---------|
| `crates/factory-types/src/lib.rs` | Add `GlobalSlotId` type |
| `crates/factory-core/src/drone/station.rs` | Add `Option<ItemType>` to config, `unconfigured()` constructor, filter logic |
| `crates/factory-core/src/world/orchestrator.rs` | New `create_station()` API, `configure_slot()` method |
| `crates/factory-core/src/world/segment.rs` | Belt wake logic on slot configuration |

## Resolved Questions

1. **Displaced items handling**: Return them to caller (Option A - simpler, more flexible)

2. **Reconfiguring with existing items**: Clear items and return them as `DisplacedItems`

## Power Behavior

The **trip initiator** pays the energy cost (from segment power buffers):
- **Pull trips**: Demander initiates → demander pays
- **Push trips**: Supplier initiates → supplier pays

Implications for out-of-power stations:
- **Powerless demander**: Cannot pull, but CAN receive push deliveries (supplier pays)
- **Powerless supplier**: Cannot push, but CAN supply items for pull trips (demander pays)

Slots themselves don't reject requests based on power - only trip initiation requires power.
