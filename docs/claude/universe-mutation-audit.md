# Universe-mutation audit

Per [`server-roadmap.md`](server-roadmap.md) §6.4. The audit catalogues every universe-level mutable state slice, its current mutator surface, and the design decision for whether and how to expose it on the wire as a `UniverseOp` variant.

This doc is the input to per-slice follow-up issues. It does **not** add wire ops — those land in subsequent PRs. Verify file:line citations against the current codebase when each follow-up issue begins; this audit was written 2026-05-06 against `crates/factory-core/src/world/orchestrator.rs` after Phase 0.

## Scope

"Universe-level" = state owned by the `Universe` struct (not by a particular `World` or `Segment`) and whose lifetime spans every world. World-scoped state (e.g. `power_cycles` per [`snapshot.rs`](../../crates/factory-core/src/world/snapshot.rs)) is out of scope and goes through the world-tier wire family (Phase 1 §6.2).

Read-only accessors and game-loop-driven internal mutators (e.g. `drain_research` invoked by the host's tick loop) are catalogued but not candidates for the wire — they are not externally triggered.

## Default policy (Phase 0 sibling-family decision)

Each candidate slice gets a `UniverseOp` variant. The lifecycle is server-origin only: `schedule_server_universe_mutation(op)` → `UniverseMutationScheduled` (broadcast) → `AppliedUniverseMutation` (broadcast). No client-origin Request/Rejected types — players signal intent via embedder-specific channels first; server logic decides whether to fire the mutation. Defaults:

- **Origin: server-only.** Universe-level mutations originate in server-side game logic (research unlocks, world add/remove, config tweaks). They land via `ServerSubsystem::schedule_server_universe_mutation` — clients do not synthesize them. Player-facing UI (e.g., a research-tree screen) sends a player INTENT through embedder-specific channels; server validates and decides whether to fire the universe mutation. The wire-level universe-mutation lifecycle is uniformly server-originated.
- **Generation tracking: no.** Universe-level IDs are insert-only monotonic by default. If a slice supports remove-and-reuse (only `drone_networks` today), escalate to the wire-ABA pattern with a generation sidecar mirrored on the wire (see [`id-generation.md`](id-generation.md) and [`wire-aba-validation.md`](wire-aba-validation.md)).
- **Cross-batch refs: not yet.** No universe-level slice today produces IDs that other ops in the same batch reference. The `AppliedMappings::Universe { mappings: UniverseIdMappings }` arm exists as a Phase-0 placeholder but `UniverseIdMappings` is empty until a slice needs it.
- **`apply_at_tick` discipline applies uniformly.** Universe-tier mutations follow the same scheduling rule as segment / world tiers ([`multiplayer.md`](multiplayer.md) §"Design rule"). Server picks `apply_at_tick = current_tick + max(delay, effective_floor())`; both server and client apply at the same tick.

Per-slice deviations from the defaults are called out in the table.

## Phase 2 deliverables — ✅ landed

Two ops shipped in Phase 2 as the first universe-mutation lifecycle proof-of-life:

- **`UniverseOp::SetResearchCap { rt: ResearchTypeId, cap: Option<u64> }`** ✅ Phase 2D. Server-origin only. Covers both `set_research_cap` and `remove_research_cap` (the latter as `cap = None`). Apply path updates the cap field only; **no wake side effect** (Approach A wake decoupling). The bitmap update + wake follow on the next tick via `UpdateResearchBlocked` detection.

- **`UniverseOp::UpdateResearchBlocked { bitmap: PackedBitmap }`** ✅ Phase 2E. Server-origin, derived. Server's `execute_tick_impl` detection (running *after* `universe.run()` so `current_tick` has advanced past the in-flight apply window): compute `proposed_research_blocked_bitmap()` (pure read of caps + accumulator). If proposed differs from currently-applied bitmap AND no pending `UpdateResearchBlocked` already targets the proposed value, schedule with `apply_at_tick = T + apply_delay`. Apply path **revalidates at apply** — recompute proposed bitmap; if bundled value matches, replace bitmap and call `wake_research_factories(rt)` for each newly-unblocked type (1→0 transitions). If stale (state changed during the window), drop the op as a no-op; server's next-tick detection schedules a fresh op. Soft-cap overshoot during the apply-delay window is deterministic on both sides (see [`server-roadmap.md`](server-roadmap.md) §6.7 and [`multiplayer.md`](multiplayer.md) §"Eventually-consistent advisory state").

**Wake API (`Universe::wake_research_factories`)** is now `pub`. Standalone callers explicitly invoke after raising caps (since `set_research_cap` no longer auto-wakes); server pipeline invokes from `UpdateResearchBlocked` apply path. Single source of truth for wake semantics.

**Single-player helper (`Universe::sync_research_blocked_bitmap`)** — recomputes the bitmap from current caps + accumulator. Phase 2E removed the inline recompute in `run_phase2`, so standalone test fixtures / single-player embedders must drive the bitmap update themselves. Phase 2O added a runtime panic guarding against client-mirror callers; the **factory-spatial extraction Step 5d removed that runtime assert** (and the `Universe::is_client_mirror` field it tested — the client-mirror mode moved to `SpatialSim`) — the client-must-not-call contract is now a **doc-comment contract** on the method (clients structurally never reach it: they receive bitmap updates exclusively via `UniverseOp::UpdateResearchBlocked`, and the spatial driver, not `Universe`, owns mirror mode). See [`spatial-boundary.md`](spatial-boundary.md).

Subsequent slices land per-issue.

## Audit table

| Slice | Field | Mutator(s) | Wire coverage | Origin | Gen tracking | Notes |
|---|---|---|---|---|---|---|
| Worlds (lifecycle) | `worlds: DenseMap<WorldId, World>` ([`orchestrator.rs:314`](../../crates/factory-core/src/world/orchestrator.rs#L314)) | `add_world` ([`L479`](../../crates/factory-core/src/world/orchestrator.rs#L479)), `ensure_world` ([`L492`](../../crates/factory-core/src/world/orchestrator.rs#L492)), `remove_world_cache` (Phase 3A) | **✅ Phase 3D** (`UniverseOp::RemoveWorld { world_id }`) for remove; `AddWorld` still future | Server-only | No (insert-only sidecar; `WorldId` slot reuse post-`RemoveWorld` enables ABA — `world_generations` sidecar is queued in roadmap §9 outstanding) | Phase 3 destructive removal: `apply_universe_op(RemoveWorld)` runs the station-removal cascade (emits cleanup for every affected flight; intra-W entries no-op via downstream guards; cross-world entries route to surviving worlds via the per-flight broadcast filter) then drops the world via `remove_world_cache`. Server scrubs every affected client's `assigned_worlds` and emits `SendWorldUnsubscribed { reason: WorldRemoved }`. `AddWorld` remains future (no wire op yet; embedders register worlds at server boot). |
| Segment lifecycle | (via `worlds`) | `add_segment` ([`L531`](../../crates/factory-core/src/world/orchestrator.rs#L531)) | None | Server-only | No | `add_segment` mints a `SegmentId` and pushes into the owning world. The wire form should ride on `AddWorldSegment { world_id, segment_payload }`; `segment_to_world` ([`L320`](../../crates/factory-core/src/world/orchestrator.rs#L320)) is updated in lockstep. |
| Slot-limit registry | `slot_limit_registry: SlotLimitConfigRegistry` ([`L358`](../../crates/factory-core/src/world/orchestrator.rs#L358)) | `add_slot_limit_config` ([`L1570`](../../crates/factory-core/src/world/orchestrator.rs#L1570)), `set_slot_limit_config` ([`L1580`](../../crates/factory-core/src/world/orchestrator.rs#L1580)) | None | Server-only | No | Both add and update exist. Registry has no remove; IDs are stable. |
| Transport-cost registry | `transport_cost_registry: TransportCostConfigRegistry` ([`L366`](../../crates/factory-core/src/world/orchestrator.rs#L366)) | `add_transport_cost_config` ([`L1324`](../../crates/factory-core/src/world/orchestrator.rs#L1324)), `set_transport_cost_config` ([`L1334`](../../crates/factory-core/src/world/orchestrator.rs#L1334)) | None | Server-only | No | Mirror of slot-limit registry shape. Updates are immediately visible to all networks referencing the config. |
| Stack-size config | `stack_size_config: StackSizeConfig` ([`L351`](../../crates/factory-core/src/world/orchestrator.rs#L351)) | `set_stack_size_config` ([`L1551`](../../crates/factory-core/src/world/orchestrator.rs#L1551)) | None | Server-only | N/A (singular, not a registry) | One mutator, one slot. Wire form is a flat `SetStackSizeConfig { config }` op. |
| Research accumulator | `research_accumulator: DenseMap<ResearchTypeId, u64>` ([`L371`](../../crates/factory-core/src/world/orchestrator.rs#L371)) | `drain_research` ([`L1434`](../../crates/factory-core/src/world/orchestrator.rs#L1434)) — game-loop only | None | **No wire op** | N/A | Game-loop driven: segments accumulate; the host drains. There is no externally-triggered mutation surface. |
| Research caps | `research_caps: DenseMap<ResearchTypeId, u64>` | `set_research_cap`, `remove_research_cap` | **✅ Phase 2D** (`UniverseOp::SetResearchCap`) | Server-origin (game logic) | No | Apply-path is cap-only; the bitmap update + factory wake follow via the Phase-2E `UpdateResearchBlocked` detection on the next server tick. |
| Research blocked bitmap | `research_blocked_bitmap: PackedBitmap` | Mutated only via `apply_universe_op` for `UpdateResearchBlocked`. The inline recompute in `run_phase2` is **deleted** (Phase 2E). | **✅ Phase 2E** (`UniverseOp::UpdateResearchBlocked`) | Server-origin | N/A | Server-side detection runs after `universe.run()` in `execute_tick_impl`. Apply path: server **revalidates** at apply (drop if proposed has changed); client **trust-mode** applies (no revalidation since partial-subscription clients lack full accumulator). Wake fires from this apply path for 1→0 transitions. |
| Drone networks (lifecycle) | `drone_networks: DenseMap<DroneNetworkId, Arc<Mutex<DroneNetwork>>>` ([`L333`](../../crates/factory-core/src/world/orchestrator.rs#L333)) | `add_drone_network` ([`L1299`](../../crates/factory-core/src/world/orchestrator.rs#L1299)), `add_drone_network_with_config` ([`L1281`](../../crates/factory-core/src/world/orchestrator.rs#L1281)) | None for create; no remove path | Server-only | **Yes — sidecar present** ([`drone_network_generations: Vec<u16>`, L336](../../crates/factory-core/src/world/orchestrator.rs#L336)) | Add path uses `DroneNetAlloc` over `DenseMap::allocate` and bumps the generation sidecar on freelist reuse. No `remove_drone_network` yet — when it lands, it must use the wire-ABA pattern (validate generation on ingress). Today's add-only path still benefits from the sidecar so future remove ops slot in symmetrically with `power_networks`. |
| Drone-network → cost-config mapping | `network_config_ids: DenseMap<DroneNetworkId, TransportCostConfigId>` ([`L340`](../../crates/factory-core/src/world/orchestrator.rs#L340)) | `set_drone_network_transport_cost_config` ([`L1350`](../../crates/factory-core/src/world/orchestrator.rs#L1350)) | None | Server-only | No (the *network ID* tracks gen via the drone_networks sidecar; the cost-config ID is monotonic) | Coupled with the registry slice. |

## Per-slice issue template

Each follow-up issue should answer:

1. **`UniverseOp` variant name and payload.** The wire form, including which IDs the op carries (with generation if §`Gen tracking` is yes).
2. **Origin policy.** Defaults to server-only per the table; deviations need explicit justification.
3. **Pre-apply validation.** What invariants the apply path must check (e.g. `AddWorldSegment` must check the world exists; `SetResearchCap` is unconditional).
4. **Side-effect path.** With Approach A wake decoupling (Phase 2), per-API side effects are removed: `set_research_cap` / `remove_research_cap` / `drain_research` no longer wake. Wakes ride the `UpdateResearchBlocked` apply path (1→0 bit transitions). For other slices (e.g., config registries), document any side effects the apply path must preserve.
5. **Test plan.** Snapshot round-trip if the slice ships in `UniverseSnapshot`; apply-time test for the new op variant; schedule → apply lifecycle test.
6. **Per-tick cost.** Validate that the new op variant's apply work is cheap relative to the segment-tick budget.

## Slices intentionally not exposed

- **`research_accumulator`** — eventually-consistent advisory state. Server-internal; not propagated on the wire. The bitmap derived from accumulator + caps is the determinism-critical thing, and it ships via the dedicated `UpdateResearchBlocked` op above. Embedder UI that wants a research-progress bar reads it via separate non-determinism-critical channels (out of scope).
- **`current_tick`** — driven by `Universe::run`; ticks are not mutations.
- **`pool: Arc<dyn SimulationPool>`** — runtime infrastructure, not game state.

## Cross-references

- [`server-roadmap.md`](server-roadmap.md) §6.4 (this audit's design context).
- [`id-generation.md`](id-generation.md) (sidecar pattern for IDs that need generation tracking).
- [`wire-aba-validation.md`](wire-aba-validation.md) (apply-time validation contract for ID-bearing ops).
