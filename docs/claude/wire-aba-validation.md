# Wire-ABA Validation

How the server protects against stale wire requests when slot reuse is in
play. Companion to [id-generation.md](id-generation.md), which covers the
internal sidecar mechanism. This doc focuses on the **wire** layer:
what runs at apply time, where rejections surface, and what cascade
semantics the protocol guarantees.

## Threat model

The server architecture allows clients to submit mutation requests
based on an arbitrarily stale view of the world (up to the resync
threshold). When a tombstoned/freelisted slot has been reused for a
different entity, a stale client request would otherwise land on the
new entity — a data-corruption-grade bug ("I clicked X and Y
changed"). Wire-ABA validation closes this path.

Threats split into:

- **Intra-tick** — internal caches holding IDs across mutation points
  inside one process. Handled by the per-array sidecar (see
  [id-generation.md](id-generation.md)).
- **Cross-process** — a laggy client's request reaching the server
  after the slot it named was freed and reallocated. **This doc.**

## Wire shape

Every wire `SegmentOp` / `PowerTopologyOp` variant that references an
existing entity carries an `*IdRef` enum with three variants:

```rust
enum FactoryIdRef {
    External { id: FactoryId, generation: u16 },
    Pending(PendingFactoryId),
    PendingInScheduled { handle: ScheduledMutationHandle, op_index: u16 },
}
```

Same shape for `StorageIdRef`, `BeltIdRef`, `RouterIdRef`, `SlotBankIdRef`,
`FluidNodeIdRef`, `FluidTankIdRef`, `PassiveFluidSourceIdRef`,
`PowerNodeIdRef`, `EnergyBufferIdRef`, `PassiveConsumerIdRef`,
`PassiveGeneratorIdRef`. `BufferedNodeRef`
(used by `AddEdge` endpoints) flattens the same three variants per kind.
(`SegmentPowerBufferWireRef` — the world-tier attach ops' ref to a
segment power buffer — is **External-only** by construction: the buffer's
lifecycle lives in segment batches, so a world batch can never name a
pending one.)

- **External**: ABA-validated. Server checks `generation` against the
  per-array sidecar at apply time. Named "External" because the
  generation claim only matters for refs that crossed a trust
  boundary — wire input from a network client, an embedder query
  result cached across a tick, a save-file id, a scenario script. Refs
  that originate inside `factory-core` and never escape don't need
  validation.
- **Pending**: positional reference to an `Add*` op earlier in the same
  batch. No generation; resolved at builder commit.
- **PendingInScheduled**: cross-batch reference to an `Add*` in a
  *different* scheduled batch. Resolved by an apply-time pre-pass that
  rewrites it into `External { id, generation }` from the referenced
  batch's `SegmentIdMappings`. Fails per-op as `UnresolvedHandle` if the handle
  is unknown, cancelled, failed, or out of range.

  **Not accepted on `Remove*` ops.** Removal targets real entities only;
  cross-batch references to pending actions belong to cancellation
  ([`CancelScheduledMutation`](../../crates/factory-protocol/src/lib.rs)), not
  removal. The resolver rejects every `Remove*` carrying a
  `PendingInScheduled` (in any of the eight Remove* variants:
  `RemoveFactory`, `RemoveStorage`, `RemoveRouter`, `RemoveSlotBank`,
  `RemoveBelt`, `RemoveFluidNode`, `RemoveTank`,
  `RemovePassiveFluidSource`) with
  `SegmentMutationErrorKind::RemovalTargetsPending` *before* the rewrite
  step, so the op can never race with the creating batch's apply.

`SegmentIdMappings` (broadcast in `AppliedSegmentMutation`) carries
`(pending_index, id, generation)` tuples for every kind so clients can
record the initial generation alongside the new id and reference the
entity in later batches as `External { id, generation }`.

## Where validation runs

The server runs validation at **apply time only**, not at schedule time.
Concretely (`factory-server/src/lib.rs:apply_single_mutation`):

1. **Cross-batch resolver** rewrites every `PendingInScheduled` into
   `External { id, generation }` using the handle index. Unresolvable
   refs become per-op `UnresolvedHandle` failures and the containing op
   is dropped from the effective batch. The resolver also enforces the
   "Remove* targets `External` only" rule: a `Remove*` op carrying a
   `PendingInScheduled` ref short-circuits to `RemovalTargetsPending`
   without attempting a rewrite, so the op is dropped before reaching
   the segment apply path.
2. **Wire validation** (`collect_wire_validation_failures`) walks every
   op's `External` refs and checks each generation claim against the
   per-array sidecar via `Universe::validate_*_ref`. Stale refs become
   per-op `StaleReference` failures and the containing op is dropped.
3. **Cascade + remap** (`remap_pending_refs_in_op`) rewrites surviving
   `BeltIdRef::Pending` and `FluidTankIdRef::Pending` refs to their
   post-filter kind-positions; refs to dropped `Add*` ops cascade to
   per-op `is_dependency_failure: true` failures.
4. **Builder commit** runs the surviving ops through
   `apply_ops_to_mutation` → `SegmentMutation::commit`. Builder failures
   surface as `Direct` (the op itself failed) or `DependencyFailed`
   (an in-batch `Pending` ref's `Add*` failed).

All four failure sources land in `AppliedSegmentMutation::operation_failures`
keyed by **original wire batch index** — clients can correlate against
`AppliedSegmentMutation::operations` (which echoes the pre-rewrite ops).

The schedule-time path (`handle_client_mutation_impl`) only checks
`SegmentMissing`. Generation claims and projected-state contradictions
are deferred to apply time. Rationale: validating at schedule time
would require a "projected sidecar" walk over `pending_segment_mutations` to
account for in-flight bumps, and the apply-time validator already has
the post-prior-applies state in hand for free. Two queued requests
that both pass schedule-time validation but race at apply time still
get the right answer — whichever lands second sees the bumped sidecar
and reports `StaleReference`.

## Rejection error taxonomy

Wire rejections distinguish:

- `SegmentMutationErrorKind::NodeNotFound` — segment unknown, or a
  schedule-time hard error.
- `SegmentMutationErrorKind::StaleReference { op_index, kind, claimed_gen, actual_gen }`
  — apply-time generation mismatch. `actual_gen = Some(n)` for live-slot
  mismatch (caller's view is older than the current allocation);
  `actual_gen = None` for tombstoned/never-existed slots. Clients
  separate "re-fetch state" from "user error" by inspecting `actual_gen`.
- `SegmentMutationErrorKind::UnresolvedHandle { handle, op_index, kind }` —
  cross-batch ref couldn't resolve. Per-op only (best-effort apply).
- `SegmentMutationErrorKind::RemovalTargetsPending { op_index, kind }` —
  a `Remove*` op carried a `PendingInScheduled` ref. Removal targets
  real entities only; cancel the referenced batch via
  `CancelScheduledMutation` instead. Per-op only.

Per-op failures carried in `AppliedSegmentMutation::operation_failures` use the
same `is_dependency_failure: bool` flag from the builder cascade so the
distinction between "this op failed directly" and "this op cascaded
from an earlier failure" survives the wire crossing.

## Type families: External vs Builder

Two parallel ref families, distinguished by trust:

| Family | Lives in | Carries generation? | `Copy`? | Serialize? |
|---|---|---|---|---|
| Wire `*IdRef::External { id, generation }` | `factory-core/world/mutation.rs` (`id_ref!` macro) re-exported through `factory-protocol` | yes | yes | yes (rkyv) |
| `Builder*Ref::Existing(id)` | `factory-core/world/mutation.rs` (`builder_ref!` macro) | no | yes | no |

External refs are the wire shape: the type that crosses a trust
boundary (network, save file, embedder cache held across a tick).
Server validates the generation at apply time via
`Universe::validate_*_ref` and converts External → Builder by
dropping the generation. Mutation methods take raw refs (or builder
refs); they trust their input by construction because every external
entry path routes through wire validation first.

There is no separate `Validated*Ref` newtype layer. Validation is a
side-effect check at the wire boundary; the validated raw ref flows
into mutation methods directly. If a future entry path bypasses wire
validation, the type system won't catch it — restrict the
constructors of raw refs (`FactoryRef::new` etc.) to `pub(crate)` if
that situation arises.

## Pending-ref cascade contract

`PendingBeltId(N)` and `PendingFluidTankId(N)` are positional:
"the N-th `AddEdge` / `AddTank` in the original wire batch". Two ways
the cascade can fire:

- **Builder cascade** — the `Add*` queued cleanly but fails at commit
  (e.g., `AddEdge` with an invalid endpoint, `AddTank` on a non-existent
  node). Builder records the pending id in its `failed_*` set and
  emits `DependencyFailed` for any later op referencing it. Covered by
  `factory_ref_dep_failed` / `tank_ref_dep_failed` / siblings.
- **Wire-layer cascade** — the `Add*` itself was filtered before
  reaching the builder (stale `External` endpoint or unresolvable
  cross-batch ref). The remap pass in `apply_single_mutation` builds
  per-kind tables `[Option<u16>]` from the original batch and either
  rewrites surviving `Pending(N)` refs to their post-filter kind-position
  or drops the referencing op as a `WireCascadeReason::DroppedAdd*`
  cascade.

Only `AddEdge` and `AddTank` are filterable at the wire layer — they're
the only `Add*` variants carrying refs that the validator or resolver
can reject. Other `Add*` kinds (factory, storage, router, station,
fluid node, fluid source) carry no refs and can't be filtered, so
their pending-ref kind-positions never shift.

## Sidecar serialization

Sidecars ride along with the segment / world snapshot. Per-segment
sidecars (`FactoryArrays.generations`, `BeltSleepArrays.generations`,
…) are part of the SoA structs that serialize with `Segment`;
`power_network_generations` is an explicit field on `WorldSnapshot`,
and `drone_network_generations` rides the spatial snapshot surface
(`SpatialUniverseContext` / `SpatialSnapshot` in `factory-drone`).
New clients joining mid-session inherit the live sidecar state through
the same snapshot mechanism used for save/load.

## Cross-segment validation

Wire `SegmentOp` is single-segment by construction — `SegmentMutationRequest`
carries one `segment_id`, and segment-local refs (factory, storage,
router, etc.) are validated against that segment's sidecar.
Cross-segment ABA in the drone path is handled separately:
`RequestId.segment_generation` defeats reuse of a freed segment
slot in flight messages (see `DroneQueues::next_request_id` in
`factory-drone/src/queues.rs`, which stamps the issuing segment's
generation into every emitted `RequestId`).

`PowerTopologyOp` is world-scoped — `ConnectPowerNodes(a, b)` can name
power nodes in different segments of the same world. Validation runs
against the world's sidecar; `validate_power_topology_ops` (client-
side pre-pass) and `apply_power_topology_ops` (server apply) share the
same checks.

## Forward-compat fields with no real sidecar

`PowerNodeId` uses a monotonic counter (no slot reuse): it is `u32`, so
exhaustion is effectively impossible. Its `External` wire variant still
carries a `generation: u16` field for symmetry, but the validator only
fires `NotFound` (slot doesn't exist) and accepts the claimed generation
as-is. Adopting a slot-reusing allocator for it would only need a new
sidecar wired into `validate_*_ref`; the wire format stays the same.

`FluidNodeId` is no longer in this category: it is `u16`, so its graph
reuses freed slots with a real generation sidecar
(`FluidNodeGraph.node_generations`) and `validate_fluid_node_ref` fires
`Mismatch` on a reused slot. See [id-generation.md](id-generation.md)
and [storage-strategies.md](storage-strategies.md).

## Save-file migration

`SAVE_VERSION` (`factory-core/src/world/snapshot.rs`) is a running
counter: any change to the archived shape of `Segment` / `World` /
`Universe` bumps it, and older blobs fail
`SpatialSim::from_save_bytes` with `SaveError::VersionMismatch`. A
`Version history` list is maintained alongside the constant in
`snapshot.rs`; the spatial wire/save surface versions separately via
`SPATIAL_PROTOCOL_VERSION` (`factory-drone-protocol`).

## Pointers

- `factory-core/src/world/wire_ops.rs` — `SegmentOp`,
  `apply_ops_to_mutation`, `validate_wire_ops`,
  `collect_wire_validation_failures`, `remap_pending_refs_in_op`,
  `build_pending_remap_tables`.
- `factory-core/src/world/power_wire_ops.rs` /
  `factory-core/src/world/power_wire_validate.rs` /
  `factory-core/src/world/power_wire_apply.rs` — power-topology wire
  IR + validator + executor.
- `factory-core/src/world/ref_validation.rs` — `StaleRefError` plus
  the generic `check_*_generation` primitives that
  `Universe::validate_*_ref` (in `orchestrator.rs` and `fluid_api.rs`)
  composes.
- `factory-server/src/lib.rs::apply_single_mutation` — single
  source of truth for the apply-time validation pipeline.
- `factory-protocol/src/mutation.rs` — `SegmentIdMappings`,
  `AppliedSegmentMutation`, `SegmentMutationErrorKind`, `OperationFailureInfo`.
