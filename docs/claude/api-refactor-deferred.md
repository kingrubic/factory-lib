# API Design Refactor — Deferred Follow-Ups

Ongoing tracking of debt items deferred out of the api-design-refactor
phases. Each entry was explicitly noted out-of-scope at the time it was
deferred; this doc is the durable list so nothing falls through.

When picking items up, delete the corresponding section from this file
in the same commit as the fix.

## From Phase 7 apply-time validator follow-up (commit TBD)

### Style / ergonomic cleanups

**S3 — Collapse five near-identical `resolve_*` closures in `power_wire_apply.rs`.**
`resolve_node` / `resolve_gen` / `resolve_buf` / `resolve_con` / `resolve_apb`
differ only in the `IdRef` variant name and the error string. Either a
macro or a generic helper with a small `ResolvableRef` trait would fold
~60 lines of boilerplate. Same shape opportunity exists in the new
`power_wire_validate.rs` once it lands.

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

**S7 — `&*self.core.universe_mut()` coercion in `ClientWorldMut::mutations()`.**
Works but reads as a trick. Add `WorldMut::universe(&self) -> &Universe`
on `factory-core` and switch the call site.

### Design

**D3 — `ClientWorldMut` carries 6 lifetime-bound borrows.**
Composition works today but won't scale if future wire families
(fluid-topology, drone-topology) add more per-client bookkeeping fields.
Group `pending_requests` / `next_request_id` / `scheduled_mutations` /
`scheduled_power_topology` into a single `ClientRequestBookkeeping<'a>`
borrowed struct owned on `ClientSubsystem`.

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
The apply-time validator from the current follow-up makes atomic
failures non-committing by rejecting pre-apply. **Multi-client race
conditions within a single tick** can still surface apply-time failures
when two requests interleave against the same apply pipeline. Rollback
(clone-before-apply-and-restore or inverse-op log) would close the
remaining gap. Priority degraded now that wire-ABA is covered by the
validator; revisit after some fleet time.

## Conventions

- When resolving an item, delete the corresponding section here in the
  same commit that fixes it. Keep the list tight.
- If a new deferral surfaces during a Phase-N review, add it here
  rather than in a phase-specific file — phase-N markers rot, this doc
  does not.
