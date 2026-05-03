# Compiled-mode segment execution

Compiled mode is an optimisation: a segment whose flow is closed and balanced
can skip its intermediate factories every tick and only step the boundary
entities (sources, exits, power generators). Net production matches what the
interpreted path would produce; per-tick belt and intermediate state can drift.

The implementation lives in:

- `crates/factory-core/src/world/compiled_state.rs` — `CompiledSegmentState`,
  `DecompileReason`, `ExternalInput`, `ExternalOutput`.
- `crates/factory-core/src/world/segment.rs` — `Segment::compile`,
  `Segment::decompile`, `Segment::run_compiled`, dispatch in `Segment::run`.
- `crates/factory-core/src/world/validation.rs` —
  `validate_compilation_eligibility`, `validate_and_build_external_io`,
  `validate_factory_readiness`, `validate_throughput`.
- `crates/factory-core/src/world/mutation.rs` — auto-decompile hook in
  `commit_inner`.

## Conservation contract

The user-facing guarantee is on **net global inventory**, not tick-exact
behaviour. After any sequence of `compile() → tick* → decompile() → tick*`,
total items across all storages match what fully-interpreted execution would
produce, modulo bounded per-tick drift in:

- belt residency (compiled mode never touches belts);
- intermediate factory phases and their input/output buffers (frozen);
- the timing of individual cycle completions.

The throughput validator is **load-bearing for conservation.** Compiled mode
trusts that the segment's production and consumption rates balance. Any hole
in `validate_throughput` (`validation.rs:1070-1076`) becomes a hole in the
conservation guarantee — runtime cannot detect imbalance because the
intermediate buffers that would back-pressure don't update.

## Rules

The design's load-bearing axioms. `run_compiled` enforces (1)–(3) at runtime;
`validate_compilation_eligibility` enforces (4)–(9) at compile time.

1. **Sources drain external storage on cycle start.** When an executed
   factory's cycle remaining-ticks hits zero and the factory has an
   `external_inputs` entry, drain `quantity` items of `item_type` from each
   listed storage. If any storage is short, decompile with
   `SourceInputDepleted`.
2. **Exits push to external storage on cycle completion.** After a successful
   pre-push availability check (`Storage::can_accept`), the recipe's output
   quantity is pushed to each `external_outputs` storage. If pre-check fails,
   decompile with `ExitOutputBlocked`. If the push itself fails despite the
   pre-check, decompile with `StorageOverflow` (invariant violation).
3. **Exits skip the input check.** Their inputs are intra-segment intermediate
   flow; we trust the throughput validator. The input buffer stays frozen.
4. **Power must be fully satisfied.** Any `satisfaction < 1024` decompiles
   with `NoPower`. The compiled hot loop always advances 1 tick per
   executed factory; partial-power scaling does not exist.
5. **Single power network.** All powered factories on the segment must share
   one `PowerNetworkId` at compile time. Cross-network segments compile-fail
   with `MultipleNetworksInCompiledSegment`.
6. **Closed under intra-segment connections aside from declared external I/O.**
   Encoded indirectly through the rules below; there is no "closure" check
   per se because mixed I/O and ambiguous I/O are rejected up-front.
7. **Throughput must balance.** `validate_throughput` (belt capacity, router
   capacity, production-vs-consumption) must accept the segment.
8. **Fluid factories cannot compile.** Any factory with non-empty
   `fluid_inputs` or `fluid_outputs` rejects with
   `FluidFactoriesInCompiledSegment`. Fluid networks are segment-local and
   compiled mode does not model them.
9. **Executed factories must be all-external or all-internal per side.**
   Mixed external (Storage) + internal (factory/router/belt/station-slot)
   edges on the same input or output side reject with
   `MixedExternalInternalIO`. Two storage edges feeding the same factory slot
   reject with `AmbiguousExternalIO` — recipe-quantity attribution is
   otherwise under-determined.

## Worked examples

1. **Pure source → belt → exit, balanced.** Source produces 1 PRODUCT every
   5 ticks; exit consumes 1 PRODUCT every 5 ticks; belt between them.
   Compiles; conservation holds per cycle. Belt residency in compiled mode
   stays frozen at the compile-time snapshot.

2. **Source → splitter → 2 intermediates → combiner → exit, balanced.** All
   four executed factories (source, both intermediates? — no: just the
   source, because intermediates are skipped) are stepped each tick. Source
   pushes once per cycle to its external output; combiner pushes once per
   cycle to its external output; intermediates and the splitter and combiner
   stay frozen.

3. **Imbalanced rates.** Source produces 1/5 ticks; exit consumes 1/4 ticks.
   `validate_throughput` rejects with `ProductionDeficit` before compile is
   reached.

4. **Recipe `2 ore → 1 widget`, both factories same cycle time.** Source
   factory drains 2 ore from external storage on each cycle start.

5. **Multi-storage-per-recipe-item.** A factory whose input slot 0 has two
   `Storage → Factory` edges is rejected with `AmbiguousExternalIO` — we don't
   guess which storage to drain.

6. **Mixed external + internal I/O.** A sink factory with input slot 0 fed by
   another factory (internal) and slot 1 fed by a storage (external) is
   rejected with `MixedExternalInternalIO` on the input side.

7. **Mid-run external input runs dry.** Source factory's external storage
   drains to zero between cycles; on the next cycle start, the pre-check
   sees insufficient items and decompiles with `SourceInputDepleted`. The
   factory's phase is restored from the snapshot; interpreted mode resumes.

8. **Mid-run topology change.** A `SegmentMutation` (closure form) or a
   `SegmentMutationBatch` submitted via `commit_segment_batch` (owned-batch
   form) adds, removes, or rewires anything on a compiled segment. Both
   forms route through `SegmentMutationBatch::commit_inner`, which detects
   `compiled_state.is_some()` and decompiles with `TopologyChanged`
   *before* applying the operations, so the snapshot can never be used
   against a mutated segment.

## Decompile triggers

`DecompileReason` (`compiled_state.rs:114-155`):

| Variant | Where it fires | Rule violated |
|---|---|---|
| `SourceInputDepleted { factory, item_type }` | `run_compiled` cycle-start drain pre-check | (1) |
| `ExitOutputBlocked { factory, item_type }` | `run_compiled` cycle-complete push pre-check via `Storage::can_accept` | (2) |
| `StorageOverflow { factory, storage, item_type }` | `run_compiled` push returned overflow despite the pre-check (invariant violation) | (2) |
| `NoPower` | `run_compiled` saw `satisfaction < 1024` | (4) |
| `ResearchCapped { factory }` | `run_compiled` saw a factory whose research output is at cap | runtime cap |
| `TopologyChanged` | `SegmentMutationBatch::commit_inner` saw a non-empty mutation on a compiled segment (reached via either `SegmentMutation::commit` or `Universe::commit_segment_batch`) | (6) |
| `UserRequested` | external `Segment::decompile` call from API | n/a |

## What is frozen vs stepped

| Component | Compiled mode |
|---|---|
| Source factory `remaining_ticks` | decremented every tick, restarted on cycle complete |
| Exit factory `remaining_ticks` | decremented every tick, restarted on cycle complete |
| Power-generator factory `remaining_ticks` | decremented every tick, restarted on cycle complete |
| Intermediate factory `remaining_ticks` | **frozen** — restored from snapshot on decompile |
| Source / exit / generator factory input buffer | **frozen**; external drain bypasses it (rule 1) |
| Source / exit / generator factory output buffer | **frozen**; external push bypasses it (rule 2) |
| Belts (item residency, sleep state) | **frozen** — woken on decompile |
| Routers (round-robin indices) | **frozen** — restored from snapshot on decompile |
| Connection buffers | **frozen** |
| External storages on `external_inputs` paths | drained on cycle start |
| External storages on `external_outputs` paths | filled on cycle complete |
| Sync bitmaps (`sync_executed_factories`) | bits set for executed factories each tick |
| Fluid networks, consumer/producer buffers | n/a — fluid factories can't compile |

## Mutation hook (closes #74)

`SegmentMutationBatch::commit_inner` decompiles any compiled segment with at
least one queued operation, before applying the operations. Reached by both
`SegmentMutation::commit` (closure form, which destructures
`{ segment, batch }` and delegates) and `Universe::commit_segment_batch`
(owned-batch form, which constructs `SegmentMutation::from_batch` and
delegates) — neither path can skip the trigger. Coarse on purpose: a
recompile after the mutation lands is cheap relative to the risk of running
with a stale `CompiledSegmentState`. Empty mutations are a no-op and leave
compiled state intact (see test `empty_mutation_does_not_decompile`).

## Brownout decompile (closes #59)

`run_compiled` checks `network_satisfactions[network_id] < 1024` at the top
of every tick and returns `NoPower`. This means satisfaction is always full
during compiled execution, which is why the loop body advances exactly 1
tick per executed factory and the obsolete `power_delivered_at_compile` /
`power_delta` plumbing was removed in this work.

## Sanity invariants under `--features sanity-check`

`Segment::sanity_check` adds a `compiled_state.is_some()` block:

- All factory IDs in `source_factories`, `exit_factories`,
  `executed_factories`, `intermediate_factories`, `factory_phases` are
  in-bounds for `factory_arrays`.
- `executed_factories ∩ intermediate_factories == ∅`.
- Recorded `power_network_id` matches every powered factory's
  `config.network_id`.
- Every storage referenced by `external_inputs` / `external_outputs` is
  in-bounds for `storages`.

## Known limitations

- **No auto-compile heuristic.** `Segment::compile()` is manual; the system
  doesn't yet promote stable segments automatically. Adding such a heuristic
  is an explicit follow-up.
- **Drone-station-fed executed factories are not supported.** A factory whose
  inputs or outputs go to/from `GraphNode::StationSlot` is treated as
  internal-side by `validate_and_build_external_io`. If such a factory is
  also classified as executed (e.g., a power generator with station-slot
  inputs), the mixed-I/O check will reject it. Compiled-mode drain/fill of
  drone station slots is future work.
- **Power-network mutations outside the segment.** A power-line mutation that
  splits/merges a network can leave a compiled segment with a stale
  `power_network_id`. This is not yet hooked. Today's safeguard is that
  segment-level mutations decompile, and most power changes go through the
  segment-level mutation path indirectly.
- **No fluid in compiled segments.** Any factory with fluid I/O blocks
  compile.

## Tests

End-to-end coverage in
`crates/factory-core/tests/execution/compiled_mode.rs`. The load-bearing test
is `conservation_through_compile_decompile_cycle`: it runs two parallel
segments (one fully interpreted, one compiled-then-decompiled) and asserts
total inventory across all storages matches.

Per-trigger coverage:

- `decompile_on_no_power` — `NoPower` at `sat == 0`.
- `decompile_on_brownout` — `NoPower` at `sat = 512` (rule 4).
- `decompile_on_exit_output_blocked` — `ExitOutputBlocked` via the
  `can_accept` pre-check.
- `decompile_on_source_input_depleted` *(unit-level)* — exercises
  `Storage::take_items_of_type` directly; the integration path is covered by
  conservation.
- `mutation_decompiles_compiled_segment` / `empty_mutation_does_not_decompile`
  — the coarse mutation hook (rule 6, #74).
- `mixed_external_internal_io_rejected` — rule 9 mixed-I/O case.
- `ambiguous_external_io_rejected` — rule 9 ambiguous-storage case.

History: closes #59 (brownout silently advanced under partial power) and #74
(mutations didn't decompile). Both bugs were real and shipped during the
multi-world work.
