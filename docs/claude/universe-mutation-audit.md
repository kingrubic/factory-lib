# Universe-mutation audit

Per [`server-roadmap.md`](server-roadmap.md) §6.4. The audit catalogues every universe-level mutable state slice, its current mutator surface, and the design decision for whether and how to expose it on the wire as a `UniverseOp` variant.

This doc is the input to per-slice follow-up issues. It does **not** add wire ops — those land in subsequent PRs. Verify file:line citations against the current codebase when each follow-up issue begins; this audit was written 2026-05-06 against `crates/factory-core/src/world/orchestrator.rs` after Phase 0.

## Scope

"Universe-level" = state owned by the `Universe` struct (not by a particular `World` or `Segment`) and whose lifetime spans every world. World-scoped state (e.g. `power_cycles` per [`snapshot.rs`](../../crates/factory-core/src/world/snapshot.rs)) is out of scope and goes through the world-tier wire family (Phase 1 §6.2).

Read-only accessors and game-loop-driven internal mutators (e.g. `drain_research` invoked by the host's tick loop) are catalogued but not candidates for the wire — they are not externally triggered.

## Default policy (Phase 0 sibling-family decision)

Each candidate slice gets a `UniverseOp` variant under `UniverseMutationRequest`. Defaults:

- **Origin: server-only.** Universe-level mutations originate in game logic (research unlocks, world add/remove, config tweaks). They land via the universe-tier analog of `ServerSubsystem::schedule_server_mutation` — clients do not synthesize them.
- **Generation tracking: no.** Universe-level IDs are insert-only monotonic by default. If a slice supports remove-and-reuse (only `drone_networks` today), escalate to the wire-ABA pattern with a generation sidecar mirrored on the wire (see [`id-generation.md`](id-generation.md) and [`wire-aba-validation.md`](wire-aba-validation.md)).
- **Cross-batch refs: not yet.** No universe-level slice today produces IDs that other ops in the same batch reference. The `AppliedMappings::Universe { mappings: UniverseIdMappings }` arm exists as a Phase-0 placeholder but `UniverseIdMappings` is empty until a slice needs it.

Per-slice deviations from the defaults are called out in the table.

## Audit table

| Slice | Field | Mutator(s) | Wire coverage | Origin | Gen tracking | Notes |
|---|---|---|---|---|---|---|
| Worlds (lifecycle) | `worlds: DenseMap<WorldId, World>` ([`orchestrator.rs:314`](../../crates/factory-core/src/world/orchestrator.rs#L314)) | `add_world` ([`L479`](../../crates/factory-core/src/world/orchestrator.rs#L479)), `ensure_world` ([`L492`](../../crates/factory-core/src/world/orchestrator.rs#L492)) | None | Server-only | No (insert-only today; no remove path) | Multi-tenant requirement: the operator-scoped server needs `AddWorld` on the wire so mid-session world allocation reaches every connected client deterministically. `remove_world` is deliberately deferred until §6.5 per-world snapshots land. |
| Segment lifecycle | (via `worlds`) | `add_segment` ([`L531`](../../crates/factory-core/src/world/orchestrator.rs#L531)) | None | Server-only | No | `add_segment` mints a `SegmentId` and pushes into the owning world. The wire form should ride on `AddWorldSegment { world_id, segment_payload }`; `segment_to_world` ([`L320`](../../crates/factory-core/src/world/orchestrator.rs#L320)) is updated in lockstep. |
| Slot-limit registry | `slot_limit_registry: SlotLimitConfigRegistry` ([`L358`](../../crates/factory-core/src/world/orchestrator.rs#L358)) | `add_slot_limit_config` ([`L1570`](../../crates/factory-core/src/world/orchestrator.rs#L1570)), `set_slot_limit_config` ([`L1580`](../../crates/factory-core/src/world/orchestrator.rs#L1580)) | None | Server-only | No | Both add and update exist. Registry has no remove; IDs are stable. |
| Transport-cost registry | `transport_cost_registry: TransportCostConfigRegistry` ([`L366`](../../crates/factory-core/src/world/orchestrator.rs#L366)) | `add_transport_cost_config` ([`L1324`](../../crates/factory-core/src/world/orchestrator.rs#L1324)), `set_transport_cost_config` ([`L1334`](../../crates/factory-core/src/world/orchestrator.rs#L1334)) | None | Server-only | No | Mirror of slot-limit registry shape. Updates are immediately visible to all networks referencing the config. |
| Stack-size config | `stack_size_config: StackSizeConfig` ([`L351`](../../crates/factory-core/src/world/orchestrator.rs#L351)) | `set_stack_size_config` ([`L1551`](../../crates/factory-core/src/world/orchestrator.rs#L1551)) | None | Server-only | N/A (singular, not a registry) | One mutator, one slot. Wire form is a flat `SetStackSizeConfig { config }` op. |
| Research accumulator | `research_accumulator: DenseMap<ResearchTypeId, u64>` ([`L371`](../../crates/factory-core/src/world/orchestrator.rs#L371)) | `drain_research` ([`L1434`](../../crates/factory-core/src/world/orchestrator.rs#L1434)) — game-loop only | None | **No wire op** | N/A | Game-loop driven: segments accumulate; the host drains. There is no externally-triggered mutation surface. |
| Research caps | `research_caps: DenseMap<ResearchTypeId, u64>` ([`L376`](../../crates/factory-core/src/world/orchestrator.rs#L376)) | `set_research_cap` ([`L1477`](../../crates/factory-core/src/world/orchestrator.rs#L1477)), `remove_research_cap` ([`L1492`](../../crates/factory-core/src/world/orchestrator.rs#L1492)) | None | Server-only | No | Exposes `set_research_cap` and `remove_research_cap` on the wire as a single `SetResearchCap { rt, cap: Option<u64> }` (encoding remove as `None`). Each set/remove needs to wake research-blocked factories — the wake side-effects happen inside the existing impls; the wire op just queues the call. |
| Research blocked bitmap | `research_blocked_bitmap: PackedBitmap` ([`L380`](../../crates/factory-core/src/world/orchestrator.rs#L380)) | None public; updated as a side-effect of `set_research_cap` / `drain_research` / segment ticks | None | **No wire op** | N/A | Pure derived state; not externally triggered. Replicated via per-tick simulation, not the wire. |
| Drone networks (lifecycle) | `drone_networks: DenseMap<DroneNetworkId, Arc<Mutex<DroneNetwork>>>` ([`L333`](../../crates/factory-core/src/world/orchestrator.rs#L333)) | `add_drone_network` ([`L1299`](../../crates/factory-core/src/world/orchestrator.rs#L1299)), `add_drone_network_with_config` ([`L1281`](../../crates/factory-core/src/world/orchestrator.rs#L1281)) | None for create; no remove path | Server-only | **Yes — sidecar present** ([`drone_network_generations: Vec<u16>`, L336](../../crates/factory-core/src/world/orchestrator.rs#L336)) | Add path uses `DroneNetAlloc` over `DenseMap::allocate` and bumps the generation sidecar on freelist reuse. No `remove_drone_network` yet — when it lands, it must use the wire-ABA pattern (validate generation on ingress). Today's add-only path still benefits from the sidecar so future remove ops slot in symmetrically with `power_networks`. |
| Drone-network → cost-config mapping | `network_config_ids: DenseMap<DroneNetworkId, TransportCostConfigId>` ([`L340`](../../crates/factory-core/src/world/orchestrator.rs#L340)) | `set_drone_network_transport_cost_config` ([`L1350`](../../crates/factory-core/src/world/orchestrator.rs#L1350)) | None | Server-only | No (the *network ID* tracks gen via the drone_networks sidecar; the cost-config ID is monotonic) | Coupled with the registry slice. |

## Per-slice issue template

Each follow-up issue should answer:

1. **`UniverseOp` variant name and payload.** The wire form, including which IDs the op carries (with generation if §`Gen tracking` is yes).
2. **Origin policy.** Defaults to server-only per the table; deviations need explicit justification.
3. **Pre-apply validation.** What invariants the apply path must check (e.g. `AddWorldSegment` must check the world exists; `SetResearchCap` is unconditional).
4. **Side-effect path.** Existing impl side-effects (e.g. `set_research_cap` → `wake_research_factories`) must be preserved when the wire op routes through `apply_pending_universe_mutations`.
5. **Test plan.** Snapshot round-trip if the slice ships in `UniverseSnapshot`; apply-time test for the new op variant; schedule → apply lifecycle test.
6. **Per-tick cost.** Validate that the new op variant's apply work is cheap relative to the segment-tick budget.

## Slices intentionally not exposed

- **`research_accumulator`, `research_blocked_bitmap`** — pure derived state, never externally triggered. Replicated via `WorldSnapshot` + per-tick simulation, not via op variants.
- **`current_tick`** — driven by `Universe::run`; ticks are not mutations.
- **`pool: Arc<dyn SimulationPool>`** — runtime infrastructure, not game state.

## Cross-references

- [`server-roadmap.md`](server-roadmap.md) §6.4 (this audit's design context).
- [`id-generation.md`](id-generation.md) (sidecar pattern for IDs that need generation tracking).
- [`wire-aba-validation.md`](wire-aba-validation.md) (apply-time validation contract for ID-bearing ops).
- [`.tmp/server-impl/phase-1-impl-notes.md`](../../.tmp/server-impl/phase-1-impl-notes.md) §"Universe-mutation audit" (working-notes anchor for this PR).
