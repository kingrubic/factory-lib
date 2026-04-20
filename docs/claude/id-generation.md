# ID Generation Sidecar Pattern

Most internal IDs in this library (`FactoryId`, `BeltId`, `RouterId`, `StorageId`,
`ConnectionBufferId`, `StationId`, `FluidNetworkId`, `PowerNetworkId`,
`PowerNodeId`, `DroneNetworkId`) are **narrow newtypes** (u16, or u32 for
universe-wide power IDs) with **no embedded generation counter**. Generation lives
in a per-array **sidecar** alongside the SoA it indexes into. External API
ingress bundles an ID with a claimed generation and validates against the
sidecar through a `Validated*Ref` wrapper.

## Why not `{ index, generation }` types

- SoA hot arrays are indexed by raw ID slot. Widening an ID from 2 bytes to 4
  bytes means every SoA field indexed by it (e.g. `is_awake: Vec<bool>`,
  `wake_at_tick: Vec<Ticks>`, `last_computed_tick: Vec<Ticks>`) pays the cost.
  For factories alone that's tens of megabytes across a large save when you
  add generation bytes to every per-entity field, not just the handle.
- Internal code never needs to verify generation: invariants are held by
  construction inside a single segment/world tick. ABA protection is only
  meaningful at the boundary where a caller hands us back an ID they received
  an arbitrary amount of time ago.
- A sidecar is a single `Vec<u16>` indexed in parallel. Reading it is one extra
  load, gated behind `Validated*Ref::validate()` at ingress.

## Shape

```rust
// In factory-types: narrow IDs with no generation.
define_simple_id!(FactoryId, u16);
define_simple_id!(BeltId, u16);

// In factory-core: per-array sidecar.
pub struct BeltSleepArrays {
    pub is_awake: Vec<bool>,
    pub wake_at_tick: Vec<Ticks>,
    pub generations: Vec<u16>,   // parallel to slots
    // ...
}

// In factory-core/world/ref_validation.rs: ingress wrapper.
// Tuple struct, module-private, no Copy/Clone — unforgeable proof
// that a claimed generation was checked against the sidecar.
pub(super) struct ValidatedBeltRef(BeltRef);

impl ValidatedBeltRef {
    pub(super) fn new(r: BeltRef) -> Self { Self(r) }
    pub(super) fn raw(&self) -> BeltRef { self.0 }
}

// Validation is driven by a Universe method, not by the ref itself.
// The claimed generation is supplied alongside the raw ref at the
// wire boundary; the method consults the sidecar and returns the
// wrapper only on success.
impl Universe {
    pub(super) fn validate_belt_ref(
        &self,
        r: BeltRef,
        claimed_generation: u16,
    ) -> Result<ValidatedBeltRef, StaleRefError<BeltRef>> { /* ... */ }
}
```

When a slot is freed, its sidecar generation is bumped. When a slot is reused,
any caller holding the previous generation fails validation cleanly at the
ingress boundary, instead of silently indexing into an unrelated entity.

## Which IDs have sidecars today

| ID | Sidecar location | Validated ref |
|----|------------------|---------------|
| `BeltId` | `BeltSleepArrays.generations` | `ValidatedBeltRef` |
| `RouterId` | `RouterArrays.generations` | `ValidatedRouterRef` |
| `StorageId` | `StorageArrays.generations` | `ValidatedStorageRef` |
| `ConnectionBufferId` | `ConnectionBufferArrays.generations` | `ValidatedConnectionBufferRef` |
| `FluidNetworkId` | `Segment.fluid_network_generations` | `ValidatedFluidNetworkRef` |
| `PowerNetworkId` | `World.power_network_generations` | `ValidatedPowerNetworkRef` |
| `DroneNetworkId` | `Universe.drone_network_generations` | `ValidatedDroneNetworkRef` |
| `FactoryId` | `FactoryArrays.generations` | `ValidatedFactoryRef` (not wired at ingress) |
| `StationId` | `SegmentStationArrays.generations` | `ValidatedStationRef` (not wired at ingress) |
| `PowerNodeId` | not applicable (monotonic allocation) | `PowerTopologyOp` ingress checks existence via `WorldRef::network_for_node` |

`FactoryId` and `StationId` have the sidecar storage *and* a `Validated*Ref`
type today, but no wire mutation handler consumes them yet — the ingress
path still accepts raw `FactoryRef` / `StationRef`. Wiring the validators
into the wire handlers is tracked as #86 (see the `TODO(#86)` gates in
`ref_validation.rs` and `orchestrator.rs`). Closing the wiring gap is
higher priority than its current status suggests because these are the
handles game code holds longest.

## Exception: `SegmentId`

`SegmentId` is the one case where generation is embedded directly in the handle:

```rust
pub struct SegmentId {
    pub index: u16,
    pub generation: u16,
}
```

Segments are heavy objects (each owns belts/factories/routers), allocated and
freed far less often than slot-level entities, and passed across many more API
boundaries (universe-wide scheduling, cross-segment power, drone flights
addressed by segment, protocol messages). The per-slot sidecar pattern would
require a sidecar on every crate that holds a `SegmentId`, and the cache-pressure
argument does not apply at segment cardinality (hundreds, not hundreds of
thousands).

## Applying the pattern

- **Do not** widen an ID type to embed a generation. If a new ID needs ABA
  protection, add a sidecar on the array that owns the slots.
- **Do not** expose a raw ID on an external ingress that can store it long-term.
  Expose a `Validated*Ref` (or construct one from the raw ID plus a generation
  source at call time) and `validate()` on entry.
- Egress of a freshly-minted ID is fine to return raw — the caller sees the
  current generation implicitly.
- When removing or overwriting a slot, bump its sidecar entry.
