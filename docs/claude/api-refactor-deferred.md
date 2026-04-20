# API Design Refactor — Deferred Follow-Ups

Ongoing tracking of debt items deferred out of the api-design-refactor
phases. Each entry was explicitly noted out-of-scope at the time it was
deferred; this doc is the durable list so nothing falls through.

When picking items up, delete the corresponding section from this file
in the same commit as the fix.

## From the Phase 7 review follow-up (commits `667b822`..`dc2f00c`)

### Style / ergonomic cleanups

**S3 — Collapse five near-identical `resolve_*` closures in `power_wire_apply.rs`.**
`resolve_node` / `resolve_gen` / `resolve_buf` / `resolve_con` / `resolve_apb`
differ only in the `IdRef` variant name and the error kind. The validator's
`power_wire_validate.rs` folds four of the five into a
`resolver_for_world_scoped_kind!` macro; the apply executor still has five
hand-rolled closures. Applying the same macro (or promoting it to a shared
helper in `power_wire_ops`) collapses ~60 lines.

**S4 — Split the 400-line match on `PowerTopologyOp` into per-kind helpers.**
`apply_power_topology_ops` has 24 arms mixing create/remove/attach/detach
for 5 entity kinds. Splitting into `apply_power_node_op`,
`apply_passive_generator_op`, etc., dispatched from a thin outer match,
would localize each kind's resolve closure + pending-table reference.
Do this concurrently with S3.

**S6 — `core_world_mut_unchecked` naming on `ListenHost`.**
"Unchecked" conventionally reads as "invariant checks skipped"; here it
means "panics on missing world + bypasses render-cache sync". Doc-clarify
the second half so callers don't reach for it as a faster-than-`world_mut`
shortcut.

### Design

**D3 — `ClientWorldMut` carries 6 lifetime-bound borrows.**
Composition works today but won't scale if future wire families
(fluid-topology, drone-topology) add more per-client bookkeeping fields.
Group `pending_requests` / `next_request_id` / `scheduled_mutations` /
`scheduled_power_topology` into a single `ClientRequestBookkeeping<'a>`
borrowed struct owned on `ClientSubsystem`.

**Structural-precondition projection in the validator.**
`power_wire_validate.rs` covers cross-world, pending-in-batch, wire-ABA,
entity-cross-world, and existence — but not projected structural
preconditions that evolve through the batch (e.g. `[Connect(a,b),
Connect(a,b)]` producing `AlreadyConnected`, or `[Attach(e, n1),
Attach(e, n2)]` producing `EntityAlreadyAttached`). Those still fall
through to apply-time and surface as `ApplyFailed`; atomic-reject
handles them correctly, so the only gap is ergonomics (apply-time
error vs. ingress error). Adding a projected entity-attachment map
and network-graph union-find to the validator's `ProjectedState`
would close this.

### Pump robustness

**D7 — Client pump orphans scheduled ops when `current_tick` skips past
`apply_at_tick`.** Both `apply_scheduled_mutations_impl` (segment) and
`apply_scheduled_power_topology_impl` (power-topology) use
`scheduled.remove(&(current_tick + 1))`. If snapshot rehydration plants
a request at `apply_at_tick = N` while the client universe is already at
`N+2` (possible after a resync race), the entry never fires or GCs.
Fix: `range(..=apply_tick).collect()` + drain, or warn+discard strictly-
past entries. Needs companion segment-mutation pump fix in the same PR.

## Previously deferred Phase 7 items (pre-existing)

**Phase 7 f/u #3 — True atomic rollback.**
The validator (`power_wire_validate.rs`) makes atomic failures
non-committing on the happy path by rejecting at ingress *and* at
apply time. **Multi-client race conditions within a single tick** can
still surface apply-time failures when two requests interleave against
the same apply pipeline in ways the re-validation misses (the race
window between re-validation and `apply_power_topology_ops` is
nonzero). Rollback (clone-before-apply-and-restore or inverse-op log)
would close the remaining gap. Priority degraded now that wire-ABA
and class-2 failures are all validator-covered; revisit after some
fleet time.

## Conventions

- When resolving an item, delete the corresponding section here in the
  same commit that fixes it. Keep the list tight.
- If a new deferral surfaces during a Phase-N review, add it here
  rather than in a phase-specific file — phase-N markers rot, this doc
  does not.
