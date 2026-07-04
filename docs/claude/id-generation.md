# ID Generation Sidecar Pattern

Most internal IDs in this library (`FactoryId`, `BeltId`, `RouterId`, `StorageId`,
`ConnectionBufferId`, `SlotBankId`, `FluidNetworkId`, `PowerNetworkId`,
`PowerNodeId`, `DroneNetworkId`) are **narrow newtypes** (u16, or u32 for
universe-wide power IDs) with **no embedded generation counter**. Generation lives
in a per-array **sidecar** alongside the SoA it indexes into. External entry
paths bundle an ID with a claimed generation and validate against the
sidecar at the wire boundary.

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
- A sidecar is a single generation column indexed in parallel. Reading it is one
  extra load, paid once at the wire ingress check. The element type is a distinct
  `#[repr(transparent)]` newtype over `u16` per container (`define_generation!`)
  — `BeltGeneration`, `SlotBankGeneration`, etc. — so the type system blocks
  cross-wiring one container's stamp into another's validation, at zero runtime
  cost (byte-identical archive; lowered back to `u16` at wire ingress via
  `Into<u16>`). The two `DenseMap`-backed network sidecars
  (`power_network_generations`, `fluid_network_generations`) stay bare `Vec<u16>`
  — they validate through a different path (`check_dense_map_generation`) and are
  outside the `TombstonedArrays` trait. `FluidNodeGeneration`
  is also a typed newtype but sits on neither a `TombstonedArrays` SoA nor a
  `DenseMap`: it is a parallel `Vec` on the `BTreeMap`-backed `FluidNodeGraph`,
  validated via `check_generation_parts` directly.

## Shape

```rust
// In factory-types: narrow IDs with no generation.
define_simple_id!(FactoryId, u16);
define_simple_id!(BeltId, u16);

// In factory-types: a distinct generation newtype per container.
define_generation!(BeltGeneration); // #[repr(transparent)] over u16

// In factory-core: per-array sidecar, born typed.
pub struct BeltSleepArrays {
    pub is_awake: Vec<bool>,
    pub wake_at_tick: Vec<Ticks>,
    pub generations: Vec<BeltGeneration>,   // parallel to slots
    // ...
}

// In factory-core/world/orchestrator.rs (and fluid_api.rs for fluid kinds):
// Validation runs at the wire boundary. The method takes the raw ref +
// claimed generation, consults the sidecar, and returns Ok(()) or a
// StaleRefError. Mutation methods downstream take raw refs and trust
// them, since every external entry path routes through wire ingress
// before reaching them.
impl Universe {
    pub(super) fn validate_belt_ref(
        &self,
        r: BeltRef,
        claimed_generation: u16,
    ) -> Result<(), StaleRefError<BeltRef>> { /* ... */ }
}
```

When a slot is freed, its sidecar generation is bumped. When a slot is reused,
any caller holding the previous generation fails validation cleanly at the
wire boundary, instead of silently indexing into an unrelated entity.

## Which IDs have sidecars today

| ID | Sidecar location | Wire validate method | Wire-consumed today? |
|----|------------------|----------------------|----------------------|
| `BeltId` | `BeltSleepArrays.generations` | `validate_belt_ref` | yes |
| `RouterId` | `RouterArrays.generations` | `validate_router_ref` | yes |
| `StorageId` | `StorageArrays.generations` | `validate_storage_ref` | yes |
| `FactoryId` | `FactoryArrays.generations` | `validate_factory_ref` | yes |
| `SlotBankId` | `SlotBankArrays.generations` | `validate_slot_bank_ref` | yes |
| `FluidTankId` | `FluidTankArrays.generations` | `validate_fluid_tank_ref` | yes |
| `FluidNodeId` | `FluidNodeGraph.node_generations` (`BTreeMap`-graph parallel `Vec`) | `validate_fluid_node_ref` | yes |
| `PassiveFluidSourceId` | `PassiveFluidSourceArrays.generations` | `validate_passive_fluid_source_ref` | yes |
| `PassiveGeneratorId` | `World.passive_generator_arrays.generations` | `validate_passive_generator_ref` | yes |
| `EnergyBufferId` | `World.energy_buffer_arrays.generations` | `validate_energy_buffer_ref` | yes |
| `PassiveConsumerId` | `World.passive_consumer_arrays.generations` | `validate_passive_consumer_ref` | yes |
| `PowerBufferId` | `Segment.power_buffer_arrays.generations` | `validate_power_buffer_ref` | yes |
| `ConnectionBufferId` | `ConnectionBufferArrays.generations` | `validate_connection_buffer_ref` | no (test-only) |
| `FluidNetworkId` | `Segment.fluid_network_generations` | `validate_fluid_network_ref` | no (test-only) |
| `FluidConsumerId` | `FluidConsumerBufferArrays.generations` | `validate_fluid_consumer_ref` | no (test-only) |
| `FluidProducerId` | `FluidProducerBufferArrays.generations` | `validate_fluid_producer_ref` | no (test-only) |
| `CyclicGeneratorId` | `World.cyclic_generator_arrays.generations` | `validate_cyclic_generator_ref` | no (test-only) |
| `PowerNetworkId` | `World.power_network_generations` | `validate_power_network_ref` | no (test-only) |
| `DroneNetworkId` | `SpatialSim.drone_network_generations` (`factory-drone`) | `SpatialSim::validate_drone_network_ref` | no (test-only) |
| `PowerNodeId` | (monotonic; no sidecar) | `PowerTopologyOp` ingress checks existence via `WorldRef::network_for_node` | n/a |

The "test-only" rows have the validator written but no wire handler reaches
them yet — clients today address those entities indirectly through their parent
ref kind (e.g. fluid consumers via the owning factory). Each gets a
`#[cfg_attr(not(test), allow(dead_code))]` gate that comes off when the first
wire op carries the kind.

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

## Segment-local entity cap (#211)

The `NONE` sentinel is *why* the cap is 65,535. Every `define_simple_id!` type is
a `u16` with `u16::MAX` reserved as `NONE` (the Option-free SoA storage detail
above), so a segment-local family has exactly **65,535 usable slots** — indices
`0..=65_534`. The 65,536th append would mint index `u16::MAX`, i.e. the `NONE`
sentinel, and silently alias "no entity" (or wrap to index 0 in release).
`factory_types::SEGMENT_LOCAL_ID_CAP` (`= u16::MAX as usize`) names this bound,
and `EntityKind` (also in `factory-types`, rkyv-derived) tags the family in both
the core error and the wire variant.

Every **sanctioned mutation ingress** pre-checks headroom before minting and
fails typed — `MutationError::EntityCapExceeded { kind: EntityKind }` per-op at
`commit_inner`; `AddSegmentError::{IdSpaceExhausted, EntityCapExceeded}` on the
universe auto-mint / detached-segment attach lane; `FluidNodeError::EntityCapExceeded`
on the direct fluid APIs — instead of wrapping the id space. The container
surface is uniform: `has_capacity() ⇔ !free_list.is_empty() || alive_count <
SEGMENT_LOCAL_ID_CAP`, so **free-list reuse at cap always succeeds** (reuse is
never gated). Multi-mint arms (e.g. `AddFactory` → factory + N connection buffers
+ fluid buffers) pre-check their **full** worst-case mint set atomically — no
partial materialization. A `debug_assert!(idx < SEGMENT_LOCAL_ID_CAP)` backstop
sits in every append branch (fires in all debug/test builds, not just
`sanity-check`) to catch any future non-ingress caller. Headroom is read via
`Segment::entity_counts() -> SegmentEntityCounts` (live counts + `cap` +
`get`/`headroom` by `EntityKind`); the raw `*_count()` accessors count tombstones.

**Contract boundary.** The typed-error contract covers the *sanctioned* mutation
ingresses only — the `commit_inner` arms, the direct fluid APIs, the insert/attach
lanes, and the detached-`Segment` constructors (a release `assert!` at the
constructor plus a typed attach-time check in `insert_segment_internal`). The raw
`&mut Segment` container accessors are internal surface: `fluid_tanks_mut` /
`fluid_sources_mut` are `pub(crate)`, `fluid_node_graph_mut` was **removed** (zero
callers — core takes a disjoint field borrow), and the one addon substrate seam
that still reaches a u16 mint — `Segment::port_state_mut` (the slot-bank surface
used by `factory-drone`, part of the spatial boundary) — is **loud in debug via
the `debug_assert!` backstop but outside the release-typed contract** until
#159 narrows it. `u32` id spaces are exempt — power/world
ids, the per-bank `SlotId`, and `GhostId.sequence` are practically inexhaustible
and carry no guard or headroom accessor. There is deliberately **no** cap-raise or
spillover machinery: a loud typed error *is* the contract.

## Applying the pattern

- **Do not** widen an ID type to embed a generation. If a new ID needs ABA
  protection, add a sidecar on the array that owns the slots.
- **External-input refs** carry an `*IdRef::External { id, generation }`
  variant on the wire, validated at apply time via `validate_*_ref`.
  Internal callers and fresh allocations don't carry generations — they're
  trusted by construction.
- Egress of a freshly-minted ID is fine to return raw — `SegmentIdMappings`
  pairs each new id with its initial generation so the next external
  reference can carry the claim.
- When removing or overwriting a slot, bump its sidecar entry.
