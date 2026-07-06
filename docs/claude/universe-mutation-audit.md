# Universe-mutation audit

Per [`server-roadmap.md`](server-roadmap.md) §6.4. The audit catalogues every universe-level mutable state slice, its current mutator surface, and the design decision for whether and how to expose it on the wire as a `UniverseOp` variant.

This doc is the input to per-slice follow-up issues. It does **not** add wire ops — those land in subsequent PRs. Verify code citations against the current codebase when each follow-up issue begins; this audit was originally written 2026-05-06 against `crates/factory-core/src/world/orchestrator.rs`. Slices that have since relocated to `factory-drone` (`SpatialSim`) are marked in the table.

## Scope

"Universe-level" = state owned by the `Universe` struct (not by a particular `World` or `Segment`) and whose lifetime spans every world. World-scoped state (e.g. `power_cycles` per [`snapshot.rs`](../../crates/factory-core/src/world/snapshot.rs)) is out of scope and goes through the world-tier wire family.

Read-only accessors and game-loop-driven internal mutators (e.g. `drain_research` invoked by the host's tick loop) are catalogued but not candidates for the wire — they are not externally triggered.

## Default policy (sibling-family decision)

Each candidate slice gets a `UniverseOp` variant. The lifecycle is server-origin only: `schedule_server_universe_mutation(op)` → `UniverseMutationScheduled` (broadcast) → `AppliedUniverseMutation` (broadcast). No client-origin Request/Rejected types — players signal intent via embedder-specific channels first; server logic decides whether to fire the mutation. Defaults:

- **Origin: server-only.** Universe-level mutations originate in server-side game logic (research unlocks, world add/remove, config tweaks). They land via `ServerSubsystem::schedule_server_universe_mutation` — clients do not synthesize them. Player-facing UI (e.g., a research-tree screen) sends a player INTENT through embedder-specific channels; server validates and decides whether to fire the universe mutation. The wire-level universe-mutation lifecycle is uniformly server-originated.
- **Generation tracking: no.** Universe-level IDs are insert-only monotonic by default. If a slice supports remove-and-reuse, escalate to the wire-ABA pattern with a generation sidecar mirrored on the wire (see [`id-generation.md`](id-generation.md) and [`wire-aba-validation.md`](wire-aba-validation.md)). The one slice that does (`drone_networks`) now lives on `factory_drone::SpatialSim`, not `Universe`.
- **Cross-batch refs: not yet.** No universe-level slice today produces IDs that other ops in the same batch reference. The `AppliedMappings::Universe { mappings: UniverseIdMappings }` arm exists as a placeholder but `UniverseIdMappings` is empty until a slice needs it.
- **`apply_at_tick` discipline applies uniformly.** Universe-tier mutations follow the same scheduling rule as segment / world tiers ([`multiplayer.md`](multiplayer.md) §"Design rule"). Server picks `apply_at_tick = current_tick + max(delay, effective_floor())`; both server and client apply at the same tick.

Per-slice deviations from the defaults are called out in the table.

## Research ops — ✅ landed

Two ops shipped as the first universe-mutation lifecycle proof-of-life:

- **`UniverseOp::SetResearchCap { rt: ResearchTypeId, cap: Option<u64> }`** ✅ landed. Server-origin only. Covers both `set_research_cap` and `remove_research_cap` (the latter as `cap = None`). Apply path updates the cap field only; **no wake side effect** (Approach A wake decoupling). The bitmap update + wake follow on the next tick via `UpdateResearchBlocked` detection.

- **`UniverseOp::UpdateResearchBlocked { bitmap: PackedBitmap }`** ✅ landed. Server-origin, derived. Server's `execute_tick_impl` detection (running *after* the sim tick so `current_tick` has advanced past the in-flight apply window; gated on `!spatial.is_client_mirror()`): compute `proposed_research_blocked_bitmap()` (pure read of caps + accumulator). If proposed differs from currently-applied bitmap AND no pending `UpdateResearchBlocked` already targets the proposed value, schedule with `apply_at_tick = T + apply_delay`. Apply path **revalidates at apply** — recompute proposed bitmap; if bundled value matches, replace bitmap and call `wake_research_factories(rt)` for each newly-unblocked type (1→0 transitions). If stale (state changed during the window), drop the op as a no-op; server's next-tick detection schedules a fresh op. Soft-cap overshoot during the apply-delay window is deterministic on both sides (see [`server-roadmap.md`](server-roadmap.md) §6.7 and [`multiplayer.md`](multiplayer.md) §"Eventually-consistent advisory state").

**Wake API (`Universe::wake_research_factories`)** is now `pub`. Standalone callers explicitly invoke after raising caps (since `set_research_cap` no longer auto-wakes); server pipeline invokes from `UpdateResearchBlocked` apply path. Single source of truth for wake semantics.

**Single-player helper (`Universe::sync_research_blocked_bitmap`)** — recomputes the bitmap from current caps + accumulator. The closed tick does not recompute the bitmap inline, so standalone test fixtures / single-player embedders must drive the bitmap update themselves. The client-must-not-call contract is a **doc-comment contract** on the method (no runtime assert): clients structurally never reach it — they receive bitmap updates exclusively via `UniverseOp::UpdateResearchBlocked`, and mirror mode lives on the spatial driver (`SpatialSim::is_client_mirror`), not `Universe`. See [`spatial-boundary.md`](spatial-boundary.md).

Subsequent slices land per-issue.

## Config-registry ops — ✅ landed (#143)

The last **core**-tier rows of the audit table (worlds lifecycle #144 aside): the slot-limit registry's two mutators and the singular stack-size config. Server-origin only, riding the same lifecycle as the research ops. The payloads are the existing `SlotLimitConfig` / `StackSizeConfig` types verbatim (already rkyv + `PartialEq` and already carried inside `UniverseContext`, so no wire-shape work). `PROTOCOL_VERSION` +1 for the three variants; `SAVE` / `SPATIAL` untouched. The consumer is server-side game logic changing configs mid-session (the classic progression case: research raises storage slot limits), which also closes the silent-desync foot-gun the direct boot APIs are in networked mode.

- **`UniverseOp::SetSlotLimitConfig { id, config }`** ✅ landed. Replace the config at `id`. **Raise-only (v1 contract)**: applies only if `config.is_raise_of(current)` (per-item union walk + default comparison). A shrink below a storage's live occupancy trips the `sanity-check` occupancy asserts (`storage.rs`, `buffer.rs`); shrink support = future work (needs explicit over-limit tolerance). Validated **twice**: schedule-time (best-effort UX — `ScheduleError::InvalidSlotLimitConfig` on an out-of-bounds id ∨ non-raise) and **apply-time** (the deterministic authority — re-checks bounds + non-zero + raise against the registry *at apply*, since a pending earlier `Set` can move "current"). An apply-time violation is a silent deterministic **no-op + `tracing::warn!`** identically on both peers (D5 — the universe tier has no `Cancelled` escalation). **One side effect (D3):** a successful apply wakes every factory + belt in each segment citing `id` (blanket per-affected-segment sweep, id-ascending, both peers) — a raise otherwise leaves a producer that had parked asleep on a full slot-limited output silently stalled.

- **`UniverseOp::AddSlotLimitConfig { config }`** ✅ landed. Append a new config, minting `registry.len()` as the id. **Deterministic, read-after-apply**: every peer applies the same ordered op stream against registries seeded in lockstep from `UniverseContext`, so the id is identical everywhere with no wire mapping (`AppliedUniverseMutation` stays payload-free). The id is readable after `apply_at_tick`, *not* at schedule time — a segment op citing it (e.g. `AddStorage`) must be submitted after the add applies or projected-state validation rejects it. Pure append: validates nothing, never wakes.

- **`UniverseOp::SetStackSizeConfig { config }`** ✅ landed. Replace the global output stack-size config. **Unrestricted** (no raise constraint — a shrink only changes future belt-emission batching, and no state "sleeps because stack size is small", so no wake fires). Apply defensively no-ops with a `tracing::warn!` on a zero-valued config (the constructors' `debug_assert!(size > 0)` is not enforced in release). **Override caveat**: entities created with an `output_stack_size_override` bake their size at creation and never observe a global change.

## Audit table

| Slice | Field | Mutator(s) | Wire coverage | Origin | Gen tracking | Notes |
|---|---|---|---|---|---|---|
| Worlds (lifecycle) | `worlds: DenseMap<WorldId, World>` ([`orchestrator.rs`](../../crates/factory-core/src/world/orchestrator.rs)) | `add_world`, `ensure_world`, `remove_world_cache` | **✅ landed** (`UniverseOp::RemoveWorld { world_id }`) for remove; `AddWorld` still future | Server-only | No (insert-only sidecar; `WorldId` slot reuse post-`RemoveWorld` enables ABA — `world_generations` sidecar is tracked under the #137 umbrella) | Destructive removal: `apply_universe_op(RemoveWorld)` runs the station-removal cascade (emits cleanup for every affected flight; intra-W entries no-op via downstream guards; cross-world entries route to surviving worlds via the per-flight broadcast filter) then drops the world via `remove_world_cache`. Server scrubs every affected client's `assigned_worlds` and emits `SendWorldUnsubscribed { reason: WorldRemoved }`. `AddWorld` remains future (no wire op yet; embedders register worlds at server boot). |
| Segment lifecycle | (via `worlds`) | `add_segment` | None | Server-only | No | `add_segment` mints a `SegmentId` and pushes into the owning world. The wire form should ride on `AddWorldSegment { world_id, segment_payload }`; `segment_to_world` is updated in lockstep. |
| Slot-limit registry | `slot_limit_registry: SlotLimitConfigRegistry` | `add_slot_limit_config`, `set_slot_limit_config` | **✅ landed** (`UniverseOp::AddSlotLimitConfig { config }`, `SetSlotLimitConfig { id, config }`) | Server-origin (game logic) | No | Both add and update ride the wire (#143). `Set` is **raise-only in v1** (`SlotLimitConfig::is_raise_of` — a shrink below live occupancy would trip the sanity-check occupancy asserts); on a successful apply it wakes every factory + belt in each segment citing `id` (D3 blanket sweep) so the raise unblocks a parked producer. `Add` mints `registry.len()` deterministically on every peer (read the id *after* apply — no wire mapping). Registry has no remove; IDs are stable. |
| Transport-cost registry | **Moved to `factory_drone::SpatialSim.transport_cost_registry`** ([`sim.rs`](../../crates/factory-drone/src/sim.rs)) | `SpatialSim::add_transport_cost_config`, `SpatialSim::set_transport_cost_config` | None | Server-only | No | No longer Universe state. Mirror of slot-limit registry shape; updates are immediately visible to all networks referencing the config. Any future wire op belongs to the spatial wire family, not `UniverseOp`. |
| Stack-size config | `stack_size_config: StackSizeConfig` | `set_stack_size_config` | **✅ landed** (`UniverseOp::SetStackSizeConfig { config }`) | Server-origin (game logic) | N/A (singular, not a registry) | One mutator, one slot. **Unrestricted** (no raise constraint, no wake — stack size sizes pull batches, it never *blocks*); apply defensively no-ops on a zero-valued config. Entities with an `output_stack_size_override` bake their size at creation and never observe a global change (#143). |
| Research accumulator | `research_accumulator: DenseMap<ResearchTypeId, u64>` | `drain_research` — game-loop only | None | **No wire op** | N/A | Game-loop driven: segments accumulate; the host drains. There is no externally-triggered mutation surface. |
| Research caps | `research_caps: DenseMap<ResearchTypeId, u64>` | `set_research_cap`, `remove_research_cap` | **✅ landed** (`UniverseOp::SetResearchCap`) | Server-origin (game logic) | No | Apply-path is cap-only; the bitmap update + factory wake follow via the `UpdateResearchBlocked` detection on the next server tick. |
| Research blocked bitmap | `research_blocked_bitmap: PackedBitmap` | Mutated only via `apply_universe_op` for `UpdateResearchBlocked`; the closed tick has no inline recompute. | **✅ landed** (`UniverseOp::UpdateResearchBlocked`) | Server-origin | N/A | Server-side detection runs in `execute_tick_impl` after the sim tick has advanced `current_tick`. Apply path: server **revalidates** at apply (drop if proposed has changed); client **trust-mode** applies (no revalidation since partial-subscription clients lack full accumulator). Wake fires from this apply path for 1→0 transitions. |
| Drone networks (lifecycle) | **Moved to `factory_drone::SpatialSim.drone_networks: DenseMap<DroneNetworkId, Arc<Mutex<DroneNetwork>>>`** ([`sim.rs`](../../crates/factory-drone/src/sim.rs)) | `SpatialSim::add_drone_network`, `SpatialSim::add_drone_network_with_config` | None for create; no remove path | Server-only | **Yes — sidecar present** (`SpatialSim.drone_network_generations: Vec<u16>`) | No longer Universe state. Add path uses `DroneNetAlloc` over `DenseMap::allocate` and bumps the generation sidecar on freelist reuse. No `remove_drone_network` yet — when it lands, it must use the wire-ABA pattern (validate generation on ingress via `SpatialSim::validate_drone_network_ref`). Today's add-only path still benefits from the sidecar so future remove ops slot in symmetrically with `power_networks`. Any future wire op belongs to the spatial wire family, not `UniverseOp`. |
| Drone-network → cost-config mapping | **Moved to `factory_drone::SpatialSim.network_config_ids: DenseMap<DroneNetworkId, TransportCostConfigId>`** | `SpatialSim::set_drone_network_transport_cost_config` | None | Server-only | No (the *network ID* tracks gen via the drone_networks sidecar; the cost-config ID is monotonic) | No longer Universe state. Coupled with the transport-cost registry slice. |

## Per-slice issue template

Each follow-up issue should answer:

1. **`UniverseOp` variant name and payload.** The wire form, including which IDs the op carries (with generation if §`Gen tracking` is yes).
2. **Origin policy.** Defaults to server-only per the table; deviations need explicit justification.
3. **Pre-apply validation.** What invariants the apply path must check (e.g. `AddWorldSegment` must check the world exists; `SetResearchCap` is unconditional).
4. **Side-effect path.** With Approach A wake decoupling, per-API side effects are removed: `set_research_cap` / `remove_research_cap` / `drain_research` no longer wake. Wakes ride the `UpdateResearchBlocked` apply path (1→0 bit transitions). For other slices (e.g., config registries), document any side effects the apply path must preserve.
5. **Test plan.** Snapshot round-trip if the slice ships in `UniverseSnapshot`; apply-time test for the new op variant; schedule → apply lifecycle test.
6. **Per-tick cost.** Validate that the new op variant's apply work is cheap relative to the segment-tick budget.

## Slices intentionally not exposed

- **`research_accumulator`** — eventually-consistent advisory state. Server-internal; not propagated on the wire. The bitmap derived from accumulator + caps is the determinism-critical thing, and it ships via the dedicated `UpdateResearchBlocked` op above. Embedder UI that wants a research-progress bar reads it via separate non-determinism-critical channels (out of scope).
- **`current_tick`** — advanced by `Universe::advance_tick`, called once per tick by the external driver (`SpatialSim::tick` / `CompositionDriver`); ticks are not mutations.
- **`pool: Arc<dyn SimulationPool>`** — runtime infrastructure, not game state.

## Cross-references

- [`server-roadmap.md`](server-roadmap.md) §6.4 (this audit's design context).
- [`id-generation.md`](id-generation.md) (sidecar pattern for IDs that need generation tracking).
- [`wire-aba-validation.md`](wire-aba-validation.md) (apply-time validation contract for ID-bearing ops).
