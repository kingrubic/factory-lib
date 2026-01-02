# Step 3: Client/Server API Design

## Goal
Solidify the World/Segment API surface for client/server implementation.

## Prerequisites
- Step 1: Power refactor complete (fuel generators segment-local)
- Step 2: Station binding revisited

## Design Decisions (from discussion)

| Decision | Choice |
|----------|--------|
| Thread Pool | Keep internal pool, expose configuration |
| Stable IDs | Already implemented via generation counters |
| Power Poles | Client-side logic |

## Current API Summary

### World-Level APIs
```rust
impl World {
    // Construction
    pub fn new() -> Self;
    pub fn new_with_threads(thread_count: usize) -> Self;

    // Segment management
    pub fn add_segment(&mut self, segment: Segment) -> SegmentId;
    pub fn remove_segment(&mut self, id: SegmentId) -> Option<Vec<Stack>>;
    pub fn mutate_segment<F>(&mut self, id: SegmentId, f: F) -> Option<Result<CommitResult, MutationError>>;

    // Power networks
    pub fn add_power_network(&mut self, network: PowerNetwork) -> PowerNetworkId;
    pub fn power_satisfaction(&self, id: PowerNetworkId) -> u64;

    // Drone networks
    pub fn add_drone_network(&mut self) -> DroneNetworkId;
    pub fn add_station(&mut self, config: StationConfig, coords: Coordinates, network_id: DroneNetworkId) -> StationId;
    pub fn bind_station_to_segment(&mut self, station_id: StationId, segment_id: SegmentId);
    pub fn set_station_power_network(&mut self, station_id: StationId, power_network_id: PowerNetworkId);

    // Cross-segment edges
    pub fn connect_segments(...) -> CrossSegmentEdgeId;
    pub fn disconnect_segments(edge_id: CrossSegmentEdgeId);

    // Execution
    pub fn run(&mut self);
}
```

### Segment Mutation APIs
```rust
impl SegmentMutation<'_> {
    // Factories
    pub fn add_factory(&mut self, spec: FactorySpec) -> PendingFactoryId;
    pub fn remove_factory(&mut self, id: FactoryId) -> &mut Self;

    // Storage
    pub fn add_storage(&mut self, spec: StorageSpec) -> PendingStorageId;
    pub fn remove_storage(&mut self, id: StorageId) -> &mut Self;

    // Belts/Edges
    pub fn add_edge(&mut self, spec: PendingEdgeSpec) -> PendingBeltId;
    pub fn remove_belt(&mut self, id: BeltId) -> &mut Self;

    // Routers
    pub fn add_router(&mut self, spec: RouterSpec) -> PendingRouterId;
    pub fn remove_router(&mut self, id: RouterId) -> &mut Self;

    // Fuel Generators (after Step 1)
    pub fn add_fuel_generator(&mut self, spec: FuelGeneratorSpec) -> PendingFuelGeneratorId;
    pub fn remove_fuel_generator(&mut self, id: FuelGeneratorId) -> &mut Self;

    // Commit
    pub fn commit(self) -> Result<CommitResult, MutationError>;
}
```

## Questions to Address After Prerequisites

1. Should `mutate_segment` be renamed for clarity?
2. Any missing query APIs needed by client/server?
3. Serialization format for network sync?
4. Error handling patterns?

## Files to Review

| File | Purpose |
|------|---------|
| `crates/factory-core/src/world/orchestrator.rs` | World APIs |
| `crates/factory-core/src/world/mutation.rs` | Mutation APIs |
| `crates/factory-protocol/` | Existing network protocol |
