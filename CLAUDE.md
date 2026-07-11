# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

**Docs are split by rot-rate.** **Architecture** lives in `docs/claude/` (durable, maintained, maintenance-clauses — how things work). **Implementation plans** live in `docs/plans/` (in-flight workstream plans grounded in current code — phasing, coupling sweeps, review; **pruned when the workstream lands**, with the enduring architecture distilled into `docs/claude/` on completion). Currently in `docs/plans/`: `addon-decouple-182.md` (the #182 addon-framework + topology plan). See `docs/plans/README.md`. The **#62/#243 router wake-fix** workstream landed (Phases 0–2, 2026-07-11; design-reviewed 1 round dual-GO + a user-requested comparative pass, whole-issue review clean — zero correctness findings): the historical 0.5/t single-branch router cap was a **parity phase-lock** — routers are purely event-woken, and a 1-item feed belt lands every router-relevant wake on one tick parity — fixed by a **router post-route self-wake** (+1, min-wins, `routed==true` only; two execution sites in lockstep, `run_router_buffer_scalar` + `execute_router_batch`) that a same-tick feed-push wake pre-empts (silent) in healthy shapes. Measured: single branches 0.5→1/t on every port-kind × buffer-regime combo (−36% CPU per delivered item in locked shapes), finite-regime convergence at priority == round-robin full duty, duty-cycled sinks at 100% of model rate. On those measurements **#220's R4/R5 wake-cap compile rules were retired** (`PriorityBranchThroughputExceeded`/`PriorityTargetContended` + `ROUTER_OUTPUT_WAKE_ROUNDTRIP_TICKS` removed — narrative PROTOCOL 53, code constant stays the `e90afa4` placeholder 0; a compiled-vs-interpreted full-rate parity pin + a duty-cycle model-rate pin stand where the rules stood), the P0 suite re-pinned from fresh measurements (`router_branch_throughput_full_duty`), and wake/state goldens stayed byte-identical (no parity fixture builds a router — verified, not assumed). The ~60µs/worker/tick pool-barrier TPS floor found while benching the premise split to **#246**; **#242** (RR router→storage flow attribution) remains open. Architecture distilled into `docs/claude/compiled-mode.md` (three-rule starvation-gate contract + retirement note), `architecture.md` (deferred-wakes + router self-wake), and the `router_priority_p0.rs` module doc (belt-geometry regime map). The **#145 spatial-tier universe ops** landed (Wave 3, P1+P2 in one combined commit `ec11a73`, 2026-07-09; design-reviewed GO over 4 Codex rounds + 1 internal constrained pass, then an implementation code review — Codex + 4 domain reviewers — that found and fixed 3 BLOCKINGs pre-commit): `SpatialUniverseOp::{AddTransportCostConfig, SetTransportCostConfig, AddDroneNetwork, SetDroneNetworkTransportCostConfig, RemoveDroneNetwork}` complete the §6.4 family at the **spatial tier** — server-origin ops riding a new `SpatialAddonScheduled::Universe` arm on the existing tag-0 scheduled lane (**not** `factory_protocol::UniverseOp`; the state is spatial-resident post-#187), mirroring the #143/#144 lifecycle (retained queue, 2N replay, Full-resync clear-then-rebuild, `HandleFamily::SpatialUniverse` with handle-retired-at-apply) under the tier's **uniformity rule** (apply verdicts read only `drone_networks` occupancy + generations + `network_config_ids` + `transport_cost_registry` + `drone_pipeline_delay` — all context-shipped unfiltered), with deterministic read-after-apply mints (lowest-freed-index + generation bump on reuse — the folded-#142 wire-ABA gate on the network-addressed ops) and the pinned pre-tick apply order Universe → SpatialUniverse → Segment on both peers. **Remove** = server-only demand-expiry sweep (network-side + queued in-window demands as wire cancels + `pending_outputs` flights through the `target_never_enqueued` suppression funnel — the #156 straddle constraint) then the shared structural drop; **in-flight flights complete untouched** (pre-enqueued peer-symmetric segment events); `active_flights` NOT scrubbed (the server's live bounce-react lookup, re-keyed by `CoreCorrelationId`); **demand-gen gained a network-liveness gate** (`network_config_ids` occupancy) making dangling refs safe pre-add AND post-remove; both install seams rebuild `drone_networks` fresh + normalize capacity to the sidecar length (interior AND trailing free-list holes ⇒ mint parity across resync/restore). SPATIAL 40→42; PROTOCOL 52/SAVE 41 untouched; every regression pin neuter-verified, plus a wire-level straddling-flight lockstep test (per-tick core+spatial hash parity through a mid-flight remove). Architecture distilled into `docs/claude/universe-mutation-audit.md` (the spatial-tier landed section + rows) + `server-roadmap.md` §6.4; pre-existing gaps filed: #234 (bounce-lookup empty after server restore), and the `fbbb258` pre-fix closed the listen-host ack-arm wrapper-decode staleness. The **#144 universe world-lifecycle ops** landed (Wave 2, P1+P2, 2026-07-07, design-reviewed 5 rounds + landing-review-passed): `UniverseOp::{AddWorld { coords }, AddWorldSegment { world_id }}` complete the §6.4 add-side — **payload-free topology ops** (content rides the segment tier; a populated payload reads per-world power topology, skeletal on unsubscribed mirrors — the review's round-1 BLOCKING) applying uniformly on every peer under the **uniformity rule** (universe-op apply paths read only universe-universal state: the worlds occupied set + the `next_segment` cursor), deterministic read-after-apply mints (`add_world_checked` id-space guard behind the infallible boot-fixture `add_world`; `Segment::empty()` shell; `ScheduledApplyHook::on_segment_added` seeds paired spatial with the registered id), plus the two review-found **full-resync straddle hardenings**: **D9** — `apply_universe_context` is world-set-authoritative (drops locally-present worlds the context omits, returning `RemovedWorldCache`s for the client's paired `SpatialSim::scrub_removed_world_addon_state`) — and **D10** — `ResyncComplete { Full }` clears the retained `scheduled_universe_mutations` queue and rebuilds it from the 2N pending replay (closes the stale-refire + the in-window cancel-leak; scheduled queue only, cancel bookkeeping deliberately survives). The folded-#140 `world_generations` sidecar stays **deferred** (leaf apply-time consumer, latest-binding on reuse; trigger = first cross-batch or client-origin world ref — `WorldId` rustdoc updated). PROTOCOL 51→52; SAVE 41/SPATIAL 40 untouched; 9 integration regressions, the D9/D10/uniformity ones non-vacuous under their own neuters. Architecture distilled into `docs/claude/universe-mutation-audit.md` + `server-roadmap.md` §6.4/§9; forward work: populated payloads / `RemoveSegment` / `on_world_added` consumer-gated in the audit doc, the cross-tier retained-queue refire wart filed as #232. The **#222 compiled-fluid** workstream landed (P1–P4, 2026-07-07, review-passed): fluid-touching segments are compile-eligible — a **validator relaxation** admitting fluid on frozen intermediates only (executed-with-fluid rejects → #230) behind the per-network exact-rational sustainability law (uniformly `S+P==C`; `P==0` ⇒ `S==C` — a review follow-up tightened the original `S≥C`, which false-accepted an unbounded passive-source pool-fill divergence), the stored pool-capacity floor, and full-satisfaction + attached-port readiness (variant rename + 4 new `CompileRejectionKind` variants, PROTOCOL 50→51), plus the one runtime fix — `FluidNetwork::rebase_across_freeze` commit-then-rebases the lazily-committed delivery counter at decompile (the design review's corroborated BLOCKING class) with a compile-tick observation clamp for restore-while-compiled — D8 direct-mutator debug-guards, and **both** client fluid render caches freezing while compiled (SAVE 41/SPATIAL 40 untouched; additive `compiled_fluid_chain_{seq,par4}` goldens; existing goldens byte-identical). Architecture distilled into `docs/claude/compiled-mode.md` (fluid eligibility + freeze contract + maintenance clause 7); forward work filed: #229 (fluid pool-capacity bookkeeping staleness — the floor guards it), #230 (executed-fluid v2 / steam generators), #231 (interpreted fluid minting quirk). The **#223 client-event-parity bundle** landed (Wave 1, S1+S2, 2026-07-06, review-passed): the ambient observational family (`GhostBuildFailed` / `ConstructionDispatchAborted` / `CargoDropped`) gains listen-host `LocalClientEvent` arms drained from the already-delivered local `SpatialTick` frame in the `SendAddonTick` translator arm (the #217 `SegmentDecompiled` precedent generalized — **parity is the documented contract**, recorded in `client-integration.md`'s event table + `networking.md`'s ambient-parity note), the client power-topology pump now indexes `AppliedMappings::World` in lockstep with the server's handle index (closing **#147**, reviving the `RemoveWorld` world-scrub arm), and a shared ingest-time `warn_if_scheduled_late` (all five scheduled families, 10 call sites) makes an under-provisioned `min_apply_latency` floor legible before the resync churn; zero version bumps. The **#143 universe config-registry ops** landed (Wave 1, P1+P2, 2026-07-06, review-passed): `UniverseOp::{SetSlotLimitConfig, AddSlotLimitConfig, SetStackSizeConfig}` ride the server-origin §6.4 lifecycle so mid-session slot-limit/stack-size changes replicate instead of silently desyncing — raise-only slot-limit v1 (apply-time re-validation is the deterministic authority; violations no-op-with-warn on both peers), a blanket per-affected-segment wake sweep on raise (closes the parked-producer silent-stall class), deterministic `len()`-based id mint for `Add` (read-after-apply, `AppliedUniverseMutation` stays payload-free), ListenHost forwarders + boot-fixture foot-gun rustdoc on every direct config mutator (`PROTOCOL` 49→50; SAVE 41/SPATIAL 40 untouched); architecture distilled into `docs/claude/universe-mutation-audit.md` + `server-roadmap.md` §6.4/§9. The **#214 client-addon render** workstream landed S1–S3 (services-resident render projections read via `RenderView` so renderers never take the sim lock; zero wire/save/hash changes) and its plan was pruned; architecture distilled into `docs/claude/addon-architecture.md` §9 / `client-facades.md` / `client-integration.md`. The **#217 compiled-mode** workstream landed (P1–P5 + a post-landing 3-reviewer architecture pass): compiled segments are production-real — **user-initiated one-shot** compile via lockstep `SegmentOp::{CompileSegment, DecompileSegment}` (Scheduled lane, apply-last-in-batch, compact typed `CompileRejected` mirror + `WorldRef::can_compile` pre-submit validator), a **conservation-sound eligibility validator** (per-item per-flow-component internal-flow balance rejecting surplus AND deficit, executed-set completion to storage-touching factories, power-online readiness, research/cross-segment/router-mode/fluid guards), the determinism-inert **depletion-horizon** sidecar, the `{StoragePull, StoragePushStacks, DrainPowerBuffer}` **decompile-hook exemption** (active out-of-band consumers no longer thrash compiled segments), pushed `SegmentDecompiled` events on **both** client arms (networked `ClientOutput` + listen-host `LocalClientEvent`; ambient-family parity gap filed #223), and **persisted `compiled_state`** (save + welcome/resync + hash/`PartialEq`; restore trusts-and-recomputes, sanity-check hard-fail on corruption) — `PROTOCOL` 46→49 / `SAVE` 40→41 across the workstream (SPATIAL 40 untouched); the review fixed the dropped power-online clause (`605a17d`) and filed #224 (belt-bottleneck throughput fidelity) + #225 (release overflow-remainder loss); forward work #218–#222 (#222 rescoped 2026-07-06 to fluid only — since **landed** 2026-07-07 — cross-segment split to #228); architecture distilled into `docs/claude/compiled-mode.md`. The **#212 generic-`Slot`** workstream landed (P0–P5): `factory-core`'s substrate container family is de-stationed/de-droned to `SlotBank`/`Slot` vocabulary (`SegmentStationArrays`→`SlotBankArrays`, `StationSlot*`→`Slot*`/`Port`, ids `StationId`/`StationSlotId`→`SlotBankId`/`SlotId`, module `drone/`→`port/`), the consumer types (`StationInfo`/`DroneError`/`DroneCountChange`) moved to `factory-drone`, and `StationSpec` split into `SlotBankSpec{config}` + an opaque `factory_spatial::TransportSeed` consumer seed (placement + drone counts) the closed core never reads — the nested-seed rkyv bytes are byte-identical to the old flat fields, so all 25 parity goldens held unmodified (SAVE 39→40 / PROTOCOL 44→45 / SPATIAL 39→40, defensive bumps for the Rust type-shape change; BuildCompat rejects mixed pre/post builds); the substrate vocabulary is distilled into `docs/claude/closed-core-boundary.md`. The flatten alternative (dissolve the bank grouping, station fully consumer-side) was rejected on evidence and filed as #213. The **#211 segment-entity-cap** workstream landed (S1–S4): every segment-local u16 id space (65,535 usable slots per family; `u16::MAX` is the `NONE` sentinel) is now a **gameplay-visible typed-error contract** — every sanctioned mutation ingress pre-checks headroom and fails **per-op** with `MutationError::EntityCapExceeded { kind: EntityKind }` (the batch continues, the segment stays valid, nothing partial mints) instead of wrapping the id space; `debug_assert!` backstops guard every append branch, free-list reuse stays ungated, and headroom is queryable via `Segment::entity_counts()` / the `segment_entity_counts` client facade (`PROTOCOL_VERSION` 45→46 for the `EntityCapExceeded` wire variant + `OperationFailureInfo.detail`; SAVE 40 / SPATIAL 40 untouched; 25 parity goldens byte-identical). The one raw addon seam (`Segment::port_state_mut`) stays debug-backstopped until #159 narrows it; architecture distilled into `docs/claude/architecture.md`, `id-generation.md`, `api-guide.md`. The **#191 power-buffer convergence** workstream landed (P1a/P1b/P2a/P2b): ONE segment-local consumer-agnostic power buffer (`PowerBufferArrays` — node-derived membership fixing the #209 class, wave-head fill, generation-gated `Immediate`-lane `DrainPowerBuffer` op + flight-tied `PowerBufferDrain` effect) now backs drone-station trip energy (consumer-side ledger + flight stamps, zero core reservation state), the depot power foot, and the combat battery; the world-tier `ActivePowerBufferArrays` entity family + its `PowerTopologyOp` wire family + the world-`Immediate` lane are **deleted** (SAVE 39/PROTOCOL 44/SPATIAL 39; wake_traj held byte-identical throughout); architecture distilled into `docs/claude/out-of-band-consumers.md`, `closed-core-boundary.md`, `architecture.md`. The #176 eager-apply render-side state-projection workstream landed (Phase 1) and Phase 2 was cancelled; its architecture is distilled into `docs/claude/overlay.md`. The #198 dimensional-storage workstream landed (D0–D4); its architecture is distilled into `docs/claude/dimensional-storage.md` (+ the in-band/out-of-band taxonomy in `docs/claude/out-of-band-consumers.md`). The #200 drone cargo-resilience workstream landed (P1 deposit-bounce + P2 distance-based pickup / withdraw-bounce backstop / #172 lock removal + review follow-up), and the **#202 station-removal** follow-up landed on top (recover a `Converted` PUSH via a predictive carry-home + notify the owner-gone A/C/G cases via an observational `CargoDropped`); the unified architecture is distilled into `docs/claude/drone-cargo-resilience.md` (the lock-layer half is in `docs/claude/reconfiguration-lockout.md`). The **#192 construction-depots** workstream landed on top of #189 (P1a placed/powered depots + distance travel + the both-peer synchronous power drain + Option C turn-around; P1b consume-at-pickup materials on the #200 bounce-react) and is distilled into `docs/claude/construction-subsystem.md`; forward work is filed (#205 relays / #206 personal roboport / #207 dimensional material backing).

**Reference docs** (architecture; read on demand from `docs/claude/`):
- [Test Organization](docs/claude/test-organization.md) — test directory layout, conventions
- [API Guide](docs/claude/api-guide.md) — layer hierarchy, usage examples, quick reference table
- [Client Integration](docs/claude/client-integration.md) — game-loop walkthrough for `NetworkedClient` and `ListenHost`, event handling, rendering, troubleshooting
- [Client Facades](docs/claude/client-facades.md) — `WorldRef`/`ClientWorldMut`/`ObservationMut`/`WorldMutator` hierarchy, borrows table, when to use which
- [Architecture](docs/claude/architecture.md) — modules, systems, buffer design, SoA placement
- [Patterns](docs/claude/patterns.md) — safe borrowing patterns
- [Future Work](docs/claude/future-work.md) — serialization notes
- [Review Checklists](docs/claude/review-checklists.md) — Rust quality + domain checklists for *code* review (the `/factory-lib-review` skill's standards)
- [Design Review](docs/claude/design-review.md) — constrained-mandate adversarial review of a *design doc* before implementation (deferral-list injection, reframed BLOCKING bar, file-don't-fold) — keeps codex/gemini from ratcheting complexity into a design; paired reviewers (external Codex + one internal Claude constrained pass, both under the *same* narrow mandate, corroborated at merge) — **not** the `/factory-lib-review` domain fan-out
- [Networking](docs/claude/networking.md) — client-server architecture, protocol messages, mutation flow
- [Multiplayer](docs/claude/multiplayer.md) — lockstep model, tickrate decisions, deployment modes, prediction-as-overlay rationale
- [ID Generation Sidecar](docs/claude/id-generation.md) — narrow IDs + per-array sidecars + wire-ingress validation (why not `{index, gen}` types)
- [Wire-ABA Validation](docs/claude/wire-aba-validation.md) — apply-time wire-ref validation, cascade + remap of pending refs, error taxonomy, pending-ref contract
- [Storage Strategies](docs/claude/storage-strategies.md) — per-entity inventory of containers (SoA, DenseMap, BTreeMap, etc.) and the DenseMap+monotonic anti-pattern
- [Scope Boundaries](docs/claude/scope-boundaries.md) — what this library does and does not do (sim only, not renderer)
- [Compiled Mode](docs/claude/compiled-mode.md) — **user-initiated one-shot compiled segments** (GH #217; fluid coverage GH #222): a balanced segment skips its whole intermediate layer (factories AND belts), stepping only boundary factories. Covers the lockstep `CompileSegment`/`DecompileSegment` wire trigger + typed `CompileRejected` + `can_compile` facade, the conservation-sound eligibility validator (internal-flow component balance, executed-set classification, power-online readiness, and the #222 **fluid contract**: intermediates-only fluid, the per-network exact-rational sustainability law + stored pool-capacity floor, satisfaction/attached-port readiness), the plan/apply runtime + `CompiledOutcome` decompile taxonomy, the **fluid freeze mechanics** (delivery-counter `rebase_across_freeze` at decompile, compile-tick observation clamp, both-client-cache render freeze), the depletion horizon, the decompile-hook exemption set + the D8 direct-fluid-mutator debug-guard lane, and the addon / power / lockstep+persistence contracts (compiled_state in save/resync/hash). Forward-work issue map inside (#218–#221, #224/#225, #228–#231). Maintenance clause inside
- [Render Overlay](docs/claude/overlay.md) — render-side **state-projection + value-prediction** layer (`OverlayService`: entity-grain fold surfaced via `RenderView::projected_*`, value + config compose, the second-ingress `try_get` discipline) + intent registries `PendingConstructions` (Add* ghosts) / `PendingRemovals` (Remove* teardown): determinism contract, lifecycle, reconcile taxonomy, handle-match drops, listen-host symmetry. (#176 Phase 1 landed; Phase 2 cancelled — pending-entity projection is a non-goal, see the doc's *Out of scope*.)
- [Construction Subsystem](docs/claude/construction-subsystem.md) — the **server-authoritative construction subsystem**: ghosts (GH #189, G0–G5) + **placed, powered depots with distance travel and consume-at-pickup materials** (GH #192 P1a+P1b). Place-and-drag default ghosts → configure → copy-paste → a construction drone flies a **material kit** out from the world's depot and builds over time, surviving the placer's disconnect, replicated to all clients; the closed core never holds a ghost — an entity becomes real only at the born-config `SegmentOp::Add*` committed at arrival. Covers: the per-segment `GhostArrays` SoA (`GhostSpec { target, materials }` bill) + `GhostState{Intent | Construction{flight} | Building{add_apply_tick, add_handle}}` lifecycle; the per-world `ConstructionDepot` (pool + generation-stamped links to an embedder-created **segment power-buffer** power foot (co-segment in the depot's anchor, since #191 P2a) and **material station** — the core never names "depot"); the **skip-scan decider** (free drone ∧ power ledger ∧ material bill, per-ghost `TripCost` with the min-2-tick pickup leg); the **wave-position rule** + the post-wave material step (both-peer correlation allocation, checked reserve, pickups keyed `dispatch+1`); the pickup-bounce **`DispatchAborted`** abort (Intent fallback) + the cancel sweep / binary aboard-gate riding the #200 bounce-react; the both-peer synchronous arrival power drain (server-only ledger, nothing pending across a save); the **two-layer bridge** + handle-match teardown + cancel-of-committed-`Add` window; the Option C turn-around; and the save/restart durable-ghost model (client-disconnect + late-join MET; server re-drive = #197). Spatial-tier throughout (`SPATIAL_ADDON_TAG`; `factory_protocol::PROTOCOL_VERSION` untouched by #192 itself). Forward work: #205 relays, #206 personal roboport, #207 dimensional backing, #204 segment-lifecycle contract. Maintenance clause inside
- [Server Roadmap](docs/claude/server-roadmap.md) — phased roadmap for `factory-server`: tiered mutation wire types (Segment / World / Universe), per-client world subscription, broadcast filtering, universe-level mutation audit, bootstrap-grace lockstep
- [Drone Subsystem](docs/claude/drone-subsystem.md) — the server-authoritative drone-network **design-of-record**: replication model, broadcast-per-flight wire envelope, per-segment apply queue, `drone_pipeline_delay`, snapshot policy. **The drone subsystem was since extracted to the `factory-drone` crate — for the as-built crate boundary + the `SpatialSim` driver see [Spatial Boundary](docs/claude/spatial-boundary.md) (authoritative for placement), and for the generic `Addon`/`CompositionDriver` framework see [Addon Architecture](docs/claude/addon-architecture.md); this doc's scheduler/wire *design rationale* remains accurate, its `Universe::*` driver/mode mechanics are pre-extraction**
- [Drone Cargo Resilience](docs/claude/drone-cargo-resilience.md) — the **bounce-and-react** cargo-conservation model (GH #200): a flight's `PortWithdraw`/`PortDeposit` are fallible — on a mid-flight slot **re-type** they **bounce** (report a transient `correlation`, mutate nothing) and the drone addon reacts in `post_core`. Covers the deposit-bounce (PUSH carry-home `BouncedRedeposit` / PULL drop `CargoDropped` / one-hop re-bounce→drop), the withdraw-bounce backstop (immediate both-peers future-keyed sweep via `WithdrawBounceSweep` + the demander re-wake), distance-based PULL pickup (`dst_arrival_tick`) + the min 1-tick leg, the **two-enqueue-path lockstep invariant** (`enqueue_flight_events` ⊕ `collect_flight_events`), the sort-before-react determinism, and the free save/restore. **GH #202 station removal** (landed on top): the matrix invariant *pickup + owner-alive → recover; pickup + owner-gone → notify; no pickup → no-op* — a `Converted` PUSH **carries cargo home** (a predictive cargo-aboard gate `dispatch_tick < apply_at_tick`, composed at the cleanup + enqueued in `react` in correlation-sorted order, direction-keyed `Converted` sweep, `pending_carry_home` staging), and the owner-gone A (cancel-sweep) / C+G (removal-cleanup, via `peek_deposit_to_station`) cases emit an observational `CargoDropped` (`pending_cargo_dropped` staging). `SPATIAL_PROTOCOL` 34→35 + core `SAVE` 31→32 (the `CancelFlightRef.direction` field). **#192 P1b made construction pickups the seam's second consumer**: the `post_core` withdraw-bounce log partitions by construction ownership before the logistics lookup (misses = unknown-to-both); construction deposit-back re-bounces resolve through the logistics unknown-flight drop arm. Maintenance clause inside
- [Universe-Mutation Audit](docs/claude/universe-mutation-audit.md) — per-slice catalogue of universe-level mutable state: current mutators, wire-coverage status, sibling-family decisions for future `UniverseOp` variants
- [Addon Architecture](docs/claude/addon-architecture.md) — **authoritative** for the generic **addon framework** (the composition layer every subsystem builds on): the in-band/out-of-band **taxonomy** (§1, moved here from out-of-band-consumers.md), the two-hook `Addon` trait + `CompositionDriver::run` tick skeleton (single trailing `advance_tick`, slice-order addons), the `factory-addon-types` leaf (`AddonTag` / the `BuildCompat` connect-time handshake / `AddonError` / `encode`/`decode_addon_frame` wire framing), the `AddonSave` composite save + state-hash (single-addon `SaveBlob` fold), the `ScheduledApplyHook` inbound-apply seam (drops the `factory-protocol → factory-drone` edge), and the generic addon wire envelope (`SendAddon*`/`ReceiveAddon*`). P0–P3 landed (#182); the multi-addon **#188** machinery (`compose_addons!`, generic `DedicatedServer<A>`, multi-addon save/hash/resync folds) stays **deferred** — blocked on a concrete in-band 2nd addon — with its design-of-record in `docs/plans/addon-decouple-182.md`. Concrete addons live in their own docs: `SpatialSim` (the sole in-band `Addon`, [Spatial Boundary](docs/claude/spatial-boundary.md)) + the out-of-band consumers ([Out-of-Band Consumers](docs/claude/out-of-band-consumers.md), [Dimensional Storage](docs/claude/dimensional-storage.md)). Maintenance clause inside
- [Spatial Boundary](docs/claude/spatial-boundary.md) — **authoritative** for the `factory-core` ⊥ `factory-drone` crate cut: ownership/dependency diagram, the closed-core proof (`cargo tree -p factory-core` ⊅ {`factory-drone`, `factory-composition`} on any edge type), the `SpatialSim` driver + the `composition::{Addon, CompositionDriver}` multi-addon orchestrator (single trailing `advance_tick`; `pub` seams stay, re-encapsulation deferred — no concrete 2nd consumer), the segment-spatial lazy-reconcile, byte-identity contract. Keep current with the boundary (maintenance clause inside)
- [Closed-Core Boundary](docs/claude/closed-core-boundary.md) — the `factory-core` ⊥ consumer cut (landed): the two-part **litmus** (read-test + seam-contraction) for substrate vs consumer classification, the agent-agnostic seam vocabulary (`PortReserve`/`PortDeposit`/`PortWithdraw`/`PowerBufferDrain` + pure-core observable projection + carrier-clean `StructuralEvent`), the substrate↔consumer state partition (drone reservoir, `is_awake`/`wake_at_tick`, `network_id`/`coordinates`, the drone-count config (now on `factory_spatial::TransportSeed`), and — since #191 — station energy links/ledgers/stamps all live outside core; slots/power/segment power buffers stay), the two-ingress taxonomy (mutation API vs effect seam), and the multi-consumer ordering constraint that makes the `Addon`/`CompositionDriver` composition semantically sound. The litmus is the living rule for classifying new state. The substrate container vocabulary is `SlotBank`/`Slot` (GH #212); *station*/*drone* are consumer vocabulary. Maintenance clause inside
- [Reconfiguration Lockout](docs/claude/reconfiguration-lockout.md) — **authoritative cross-crate placement map** for the scheduled-reconfiguration gating family: the `factory-core` 0-lead op-gate (`ApplyContext`, #172 P2-a), the server-only `factory-drone` drone-scheduler lock + pickup-horizon `[A−D,A]` reader (#172 P2-b), and the `factory-server` player-mutation accept-gate + conflict matrix (#174, **per-op best-effort**: conflicting ops ride `SegmentMutationScheduled.reconfig_rejected` → skipped at apply → `operation_failures`, survivors apply; atomic whole-batch reject-at-accept mode declined #181 — preview is a client-side concern served by the read-only pre-submit validators). Explains the "correctness-for-drones / exclusivity-policy-for-players" split, the `apply_at_tick > now` window, and determinism (skip-set rides the wire). Keep the placement table current on any cross-crate move (maintenance clause inside)
- [Out-of-Band Consumers](docs/claude/out-of-band-consumers.md) — **authoritative** for the seam an out-of-band subsystem uses to consume factory resources and the per-op apply-latency tiers (#186/#198; battery retiered by #191); the in-band/out-of-band **taxonomy** now lives in [Addon Architecture](docs/claude/addon-architecture.md) (§1 here recaps it). Out-of-band = runs *beside* the core loop at its own cadence (NOT a `CompositionDriver` `Addon`), reads a snapshot, writes back via the **mutation API** (not the addon-internal effect seam). A combat turret = an ammo **storage** + a battery modelled as a **segment power buffer** (`PowerBufferRef` — charges at the same priority as factories; NOT a drone station): both writes ride ONE segment `Immediate` batch — ammo via `StoragePull`, energy via `SegmentOp::DrainPowerBuffer` (best-effort/clamped, generation-gated via `PowerBufferArrays::drain_checked`). The `{Immediate, Scheduled}` latency split: the single `min_apply_latency` bundles 4 guarantees (lockstep / cancel / #172 reconfig-drain / reservation); best-effort consumption (`StoragePull` / `StoragePushStacks` / `DrainPowerBuffer`, all segment-tier — the world tier has no `Immediate` lane since #191 P2b) needs none beyond lockstep → applies at `IMMEDIATE_APPLY_LATENCY=1` via `segment_batch_floor`, drone/structural ops keep the floor. The §3.1 checklist is the rule for new ops/tiers; §3.2 records why the second fixed lane is lockstep-safe (apply-time generation gate / #119 discipline + research's order-guard is universe-tier). Combat is the **embedder-side** out-of-band consumer (out-of-band by force: 64 TPS, binary-bridged, 2 reads+2 writes); **dimensional storage** (#198, next bullet) is the first **lib-resident** out-of-band addon. The in-band addon framework (#188) stays deferred (no in-band 2nd consumer) — see [Addon Architecture](docs/claude/addon-architecture.md). Maintenance clause inside
- [Dimensional Storage](docs/claude/dimensional-storage.md) — the **lib-resident out-of-band addon** (#198, `factory-dimensional-storage` crate): a universe-wide shared item pool. The `DimensionalPool` ledger (per-item buckets + soft caps + tentative withdraw reservations — **server-authoritative advisory**, off the lockstep wire) + endpoint registry (**server-only**: persisted, NOT replicated; the embedder owns endpoint identity client-side). Endpoints = capacity-1 core `Storage` + per-slot `SlotFilter::Typed(T)` (the only core change). The per-tick reconcile schedules `Immediate`-lane `StoragePull` (pushers→pool) / `StoragePushStacks` (pool→pullers) and **settles the ledger at apply** against `OpResult` (§4.1 — the determinism-critical contract: credit pulled / debit `reserved−leftover`, release the rest; never at schedule). Driven by `run_dimensional_bridge` in `execute_tick_impl` (mirrors the #189 construction bridge). Replication = a **folded** advisory wire (`DimensionalMessage::{Snapshot,Delta}`, **no `-protocol` crate**): a `BroadcastDimensional` changed-`{buckets,caps}` delta every `DIMENSIONAL_BROADCAST_INTERVAL=10` ticks + a per-client `SendDimensional` full snapshot at welcome/full-resync; a thin client `DimensionalPoolMirror` (on `ClientServices`, NOT `is_client_mirror`). Persistence = a **parallel save artifact** (`FLIBDIMS`/`DIMENSIONAL_SAVE_VERSION`, NOT the core `SaveBlob`) with **orphan-release on restore** (a pending op dropped across a disk save → reservation released, items stay in the pool). **Zero new lockstep-critical state**; crate-local save/wire versions, independent of core `SAVE_VERSION`/`PROTOCOL_VERSION` (#185 BuildCompat N/A — embedder owns the version check). Maintenance clause inside

## Build and Test Commands

```bash
# Run all tests (nextest for unit/integration, cargo test for doctests)
# Uses --features sanity-check for fast per-commit runs (~seconds for stress tests)
cargo nextest run --features sanity-check
cargo test --doc

# Run all tests including full-scale stress tests (~45s extra)
# The `stress` nextest profile selects the large `*_stress_full` variants
# (larger entity counts, more ticks); see "Stress Tests" below.
cargo nextest run --profile stress --features sanity-check

# Run everything else at full feature scope (no stress-test scaling — that is
# profile-selected, not feature-gated)
cargo nextest run --all-features

# Run a specific test
cargo nextest run --features sanity-check <test_name>

# Build
cargo build

# Check (faster than build, no codegen)
cargo check

# Format code (auto-runs on commit)
cargo fmt --all

# Lint (runs on commit, must pass with no warnings)
cargo clippy --all-targets --all-features -- -D warnings
```

### Sanity-Check Feature

The `sanity-check` feature flag enables runtime invariant checking (`debug_assert!`) inside `sanity_check()` methods on `Segment`, `ConnectionBufferArrays`, `RouterArrays`, `FactoryArrays`, etc. These checks catch bugs like tombstone bookkeeping errors that are invisible without the flag.

**Always run tests with `--features sanity-check`** (or `--all-features`). Test failures are almost never transient — if a test fails, it's a real bug. The sanity-check feature is the most common reason a test passes without flags but fails with them.

### Stress Tests

Stress-test scale is selected by **nextest profile**, not a Cargo feature. Each scaled stress test ships two variants sharing one helper body:

- a small **smoke** variant (e.g. `dense_connection_50_inputs`, ~10 producers / ~200 ticks) that runs every commit and in regular CI, giving cheap per-commit coverage of the belt-scheduling / cross-segment / fluid code paths; and
- a large **`*_stress_full`** variant (e.g. `dense_connection_50_inputs_stress_full`, ~50 producers / ~2500–5000 ticks).

The `default` and `ci` profiles exclude the full-scale variants (`default-filter = "not test(stress_full)"`); the dedicated `stress` profile runs *only* them (`default-filter = "test(stress_full)"`, with a `stress` test-group capping concurrency). See `.config/nextest.toml`.

```bash
# Full-scale stress run (what .github/workflows/stress-tests.yml uses)
cargo nextest run --profile stress --features sanity-check

# A single full-scale test outside the stress profile
cargo nextest run --features sanity-check -E 'test(stress_full)' --ignore-default-filter
```

`stress_test_large_factory_count` is a fixed-scale stress test (no smoke/full split) and runs every commit.

### Client-Cache-Tracking Feature

The `client-cache-tracking` feature gates the per-segment `CacheTracking` substruct's mutators (`mark_*_dirty`, `mark_*_removed`, `mark_factory_buffer_ids_changed`, `prepare`, `clear`). Server-only builds (binaries depending on `factory-server` but not `factory-client`) compile every mutator to a no-op. The feature is implied by `sanity-check`, and is declared unconditionally on `factory-client`'s `factory-core` dep — so the typical dev workflow always has it enabled. To verify the off-feature path doesn't bitrot:

```bash
cargo check -p factory-server --no-default-features
cargo nextest run -p factory-core --no-default-features
cargo clippy --all-targets --no-default-features -- -D warnings
```

`factory-core/src/utils/cache_tracking.rs` documents the feature's full surface.

### Multi-threaded sim/render wrappers

`factory-client` and `factory-host` ship `ConcurrentNetworkedClient` and `ConcurrentListenHost` — `Mutex<SimSlot>` + `RwLock<ClientServices>` wrappers around the bare types, so a sim thread can run `tick_sim` without blocking render threads holding `render_view()` read guards. Always available; no feature flag. `parking_lot` is a mandatory dep on both crates. Single-threaded embedders that never reference the wrapper still pay the dep's compile time, but link-time DCE prunes unused wrapper code. See `docs/claude/client-integration.md` ("Multi-threaded sim/render") and `docs/claude/client-facades.md` ("Concurrent wrappers") for the full design.

## Pre-commit Hooks

The repository has a pre-commit hook that:
1. Runs `cargo fmt --all` and stages changes
2. Runs `cargo clippy` with no features and with all features (`-D warnings`, treats warnings as errors)
3. Runs `cargo doc --no-deps --all-features` (the workspace `[lints.rustdoc]` config denies broken / private / redundant intra-doc links — `cargo clippy` does not run rustdoc, so this step is what actually enforces them)
4. Runs `cargo nextest run --features sanity-check`

All four must pass before commits succeed.

## Workspace Structure

This is a Cargo workspace for factory game simulation with transport-agnostic client-server networking — the library defines the protocol messages (rkyv-serialized) and the embedding application handles socket I/O (QUIC, TCP, WebSocket, etc.):

```
factory-lib/
├── Cargo.toml                    # Workspace root
├── crates/
│   ├── factory-types/            # Shared primitives + IDs (wire format)
│   ├── factory-spatial/          # Leaf: spatial-topology substrate (coords + Fixed + metric)
│   ├── factory-core/             # CLOSED deterministic sim (no drone/scheduler)
│   ├── factory-addon-types/      # Leaf: addon-framework primitives (AddonTag/BuildCompat)
│   ├── factory-composition/      # Addon/CompositionDriver — generic multi-addon
│   │                             #   tick orchestrator (addon-agnostic; deps core + addon-types)
│   ├── factory-protocol/         # Core network messages (rkyv serialization)
│   ├── factory-drone/            # Drone/spatial subsystem + SpatialSim driver
│   │                             #   (re-exports factory-composition as ::composition)
│   ├── factory-drone-protocol/   # Spatial wire messages (no factory-protocol edge)
│   ├── factory-dimensional-storage/  # Out-of-band addon: universe-wide item pool
│   │                             #   (ledger + advisory wire + client mirror; deps
│   │                             #   core+types only; NOT a composition::Addon)
│   ├── factory-server/           # Authoritative server (composes core ⊕ SpatialSim)
│   ├── factory-client/           # Game-engine integration (core ⊕ mirror SpatialSim)
│   └── factory-host/             # In-process ListenHost (server+client co-located)
```

### Crate Dependency Graph

The drone/spatial subsystem lives in `factory-drone`, layered **on top**
of the closed core (it was extracted out of `factory-core`).
**`docs/claude/spatial-boundary.md` is the
authoritative ownership/dependency diagram** (kept current by its
maintenance clause); the summary:

```
        factory-types          factory-spatial   (leaf primitives)
             │  └──────┬───────────┘   │
             ▼         ▼               ▼
            factory-core          (CLOSED deterministic sim; no drone/
             │   ▲   ▲             scheduler; exposes the pub sub-tick
             │   │   │             seams the orchestrator drives)
             │   │  factory-composition   (Addon + CompositionDriver —
             │   │   ▲             the generic, addon-agnostic orchestrator)
             │   │   │
             │  factory-drone ──────► (SpatialSim: the production Addon;
             │   ▲       ▲               drone scheduler/flights; re-exports
             │   │       │               factory_composition as ::composition)
             ▼   │       │
  factory-protocol   factory-drone-protocol   (NO factory-protocol
       │         │       │                       edge — one-way)
       └──────┬──┴───┬───┘
              ▼      ▼
   factory-server   factory-client   ──►  factory-host
   (compose core ⊕ SpatialSim, PAIRED; the embedder runs the
    CompositionDriver / SpatialSim::tick — core never calls into spatial)

  closed-core proof:  cargo tree -p factory-core  ⊅  {factory-drone,
  factory-composition}  (no edge on ANY type, NORMAL or DEV; CI #[test]
   `crates/factory-drone/tests/closed_core_boundary.rs`)

  addon-framework leaf:  factory-addon-types (AddonTag/BuildCompat) is a
  leaf depended on by factory-composition, factory-drone, both protocol
  crates, and the embedders — omitted from the diagram above for clarity.

  out-of-band addon:  factory-dimensional-storage (deps factory-core +
  factory-types only — NO composition/drone edge) sits beside the tick,
  consumed by the embedders (server/client/host). The server owns its
  DimensionalStorage on ServerSubsystem; the client owns a thin
  DimensionalPoolMirror on ClientServices. Omitted above; see
  docs/claude/dimensional-storage.md.
```

### Crate Descriptions

| Crate | Description |
|-------|-------------|
| **factory-types** | Shared ID types and primitives with rkyv derives for wire format |
| **factory-spatial** | Leaf crate: the **spatial-topology substrate** — world/local coordinates, `GlobalPosition`, `WorldGeometry`, `DroneModeConfig`, the `Fixed` fixed-point type, and the deterministic distance metric. The closed core names these without gaining a driver edge; position-aware consumers (the `factory-drone` subsystem, future combat) build on it. (Promoted from the former `factory-spatial-types` leaf in #187 Phase 2c.) |
| **factory-core** | **Closed** deterministic simulation: segments, factories, belts, power, fluid, research. **No drone scheduler/networks** (extracted). Exposes the generic two-lane effect seam + the `pub` closed-tick sub-phase seams (`run_closed_tick_core_pre`/`_core_wave`/`advance_tick`/`prepare_sync_bitmaps_all`/`drain_structural_log`) the external driver sequences |
| **factory-composition** | The generic **`Addon`/`CompositionDriver`** multi-addon tick orchestrator over core's `pub` seams — addon-agnostic, no spatial/drone knowledge (deps `factory-core` + `factory-addon-types` + rkyv/tracing/xxhash-rust/flate2 — no spatial/drone edge). Re-exported by `factory-drone` as `factory_drone::composition` |
| **factory-addon-types** | Leaf crate: addon-framework primitives (`AddonTag`, `BuildCompat`, `AddonError`, `encode_addon_frame`/`decode_addon_frame`) shared by the orchestrator, the drone addon, and the connect-time build-compat handshake — addon-agnostic, depends on `rkyv` only (#182/#185) |
| **factory-protocol** | Core network messages: `ServerTick`, `ClientHello`, `ServerWelcome`, etc. |
| **factory-drone** | The drone/spatial subsystem layered on top of the closed core: `DroneNetwork`/scheduler/`FlightArrays`, the `SpatialSim` driver, per-segment spatial state, and the drone/spatial wire enums (`FlightInfo`, `CancelOp`, `DemandExpired`, `CapacityUpdate`, …; moved here from the substrate leaf in #187 Phase 2a). `SpatialSim` is the production `Addon`; `SpatialSim::tick` = `CompositionDriver::run([self]); take_outputs()`. (Renamed from `factory-spatial` in #187 Phase 2b.) |
| **factory-drone-protocol** | Spatial wire messages (`SpatialTick`, `DroneSegmentOutputs`, resync projections). Depends on `factory-drone`/`factory-core`; **no `factory-protocol` edge** (one-way) |
| **factory-dimensional-storage** | The **out-of-band** dimensional-storage subsystem (#198, the first lib-resident out-of-band addon): a universe-wide shared item pool — `DimensionalPool` ledger (per-item buckets + soft caps + tentative withdraw reservations, server-authoritative advisory) + endpoint registry + the per-tick settle-at-apply reconcile (`Immediate`-lane `StoragePull`/`StoragePushStacks`) + a **folded** advisory `{buckets, caps}` wire (`DimensionalMessage`, no `-protocol` crate) + a thin client `DimensionalPoolMirror` + a parallel save artifact. Deps `factory-core` + `factory-types` + rkyv/flate2 — **no** `factory-composition`/`factory-drone` edge (not an in-band `Addon`). See [docs/claude/dimensional-storage.md](docs/claude/dimensional-storage.md) |
| **factory-server** | Authoritative simulation: composes `core ⊕ SpatialSim` (paired), ticks via the driver, validates mutations, emits protocol messages — transport is the embedder's job |
| **factory-client** | Client library for Bevy/Godot: local closed core + a mirror `SpatialSim` (scheduler gated off) synced from the wire |
| **factory-host** | In-process `ListenHost` — server + client co-located for single-player / integration tests |

## Key Type Aliases

```rust
// Simulation primitives
pub type Ticks = u32;              // Simulation time (~4.29B ticks, ~4.25 years at 32 TPS)
pub type Energy = u64;             // Joules (J)
pub type Power = u64;              // Joules per tick (J/tick); display watts = power * TPS
pub const ITEM_SIZE: u16 = 128;    // Size of one item slot on a belt
pub const TICK_NEVER: Ticks = Ticks::MAX;  // Sentinel: no wake scheduled

// Item types
pub type ItemType = u16;           // Item identifier

// Belt types
pub type BeltSpeed = u8;           // Distance units per tick (1..=ITEM_SIZE)
pub type BeltDistance = u16;       // Belt distance in world units (max ~511 items)

// Fluid types
pub type FluidType = u16;          // Fluid identifier (parallel to ItemType)
pub type FluidVolume = u32;        // Volume in millibuckets (mB); 1000 mB = 1 bucket
pub type CompactFluidVolume = u16; // Narrow FluidVolume for per-factory SoA buffers (max ~65 buckets)
pub type FluidRate = u32;          // Fluid flow rate in mB/tick
```

All ID types provide `NONE`/`is_none()`/`to_option()` sentinel methods for Option-free SoA storage. Global power IDs (`PowerNetworkId`, `PowerNodeId`) use `u32` internally. Segment-local IDs (`FactoryId`, `BeltId`, `RouterId`, `StorageId`, `ConnectionBufferId`, `SlotBankId`, `FluidNetworkId`, `FluidNodeId`) use `u16` for cache efficiency. Note: `FluidNetworkId` and `FluidNodeId` are segment-local (allocated per-segment); use `FluidNetworkRef`/`FluidNodeRef` (which pair the ID with a `SegmentId`) for cross-segment references. Power IDs are globally unique.

## Design Philosophy

- **Memory bandwidth over compute**: Factory simulations are bottlenecked by memory bandwidth and cache pressure, not ALU throughput. Thousands of entities are ticked per frame, so the hot loop is "load state, do trivial math, store state" repeated across large arrays. Optimise for fewer cache misses and smaller working sets — not fewer instructions. This principle motivates SoA layout, sleep/wake skipping, and keeping hot fields narrow.
- **SoA over AoS**: Hot execution data uses Structure-of-Arrays for cache efficiency (e.g., `FactoryArrays`, `RouterArrays`, `PowerBufferArrays`)
- **Lazy evaluation**: Components sleep when idle and wake on events or scheduled ticks. Lazy-evaluated fields (e.g., consumer fluid levels) are stale in raw SoA storage between wakes. Never expose these directly in the `factory-client` public API — clients must read them through a caching + interpolation layer (e.g., `FluidBufferCacheEntry`) that syncs on wake and interpolates between ticks.
- **Segment-local data**: All mutable state lives in segments for future parallelism
- **Compile-time checking**: Prefer compile-time over runtime checks (avoid `RefCell`)
- **Safe borrowing**: Use `split_at_mut` for multiple mutable references, or use disjoint field borrows. `factory-core` forbids `unsafe` crate-wide via `#![deny(unsafe_code)]` with **exactly one** `#[allow(unsafe_code)]` opt-out on [`execution::ThreadPool::run_per_worker`](crates/factory-core/src/execution/thread_pool.rs) — a lifetime transmute that hands a non-`'static` closure to persistent worker threads (same pattern as `std::thread::scope`). Any new `unsafe` requires explicit justification in review.
- **Threading**: Parallel segment execution goes through the `SimulationPool` trait. The orchestrator partitions segments into per-worker bins by `segment_id % worker_count`, so segment X runs on the same OS thread every tick — critical for L1/L2 residency in the memory-bound hot loop. Three broadcast-barrier dispatches per tick share that partition: the core segment wave (which opens each segment's slot with the wave-head substrate apply), and the spatial addon's two `post_core` parallel segment visits (per-segment post-gen + the capacity-scatter half of `sync_capacity_and_swap`), issued through the scoped `Universe::for_each_segment_parallel` seam (work is scoped per SEGMENT, core owns the partition, and this is the only pool exposure to addons; the pool itself enforces dispatch exclusion, see `SimulationPool`'s contract; narrowing the locked-segment surface the seam hands out is GH #159). The per-world power phase issues one additional dispatch on its own `network_id % worker_count` partition (not segment-keyed; see docs/claude/architecture.md). The drone scheduler is pipelined one tick deep on a persistent `SpatialSim`-owned worker thread (spawned once, parked on channel recv between jobs; hand-off in `pre_core`, result barrier at the `post_core` tail), overlapping the core wave without squatting on a broadcast-barrier pool worker. Callers may supply their own pool via `Universe::new_with_pool` if the pool can broadcast one closure per worker (e.g. `rayon::ThreadPool::broadcast`); work-stealing `spawn` pools cannot preserve affinity and should fall back to the default `ThreadPool`.
- **Data-oriented design**: Keep systems modular; `World` orchestrates phases but doesn't absorb all storage
- **Sentinel values over `Option` in SoA arrays**: Never use `Vec<Option<T>>` in SoA types — `Option<T>` doubles the width of small types (e.g., `Option<usize>` = 16 bytes vs 8 bytes), wasting cache lines across thousands of entities. Use sentinel constants instead (e.g., `PowerNetworkId::NONE`). All ID types provide `NONE`, `is_none()`, and `to_option()`. Public API methods may still accept/return `Option<T>` — the sentinel is an internal storage detail. `Option` is fine for cold-path SoA fields and non-SoA fields where there's no multiplicative cache pressure.

## Breaking Changes Policy

**Breaking changes are acceptable.** This library is in active development and API stability is not a priority. When refactoring:
- Remove deprecated APIs rather than maintaining backward compatibility
- Update serialization formats as needed (saved state compatibility is not required)
- Simplify code by removing legacy code paths
- Update all call sites when changing APIs

## Rust Edition

Uses Rust edition 2024.

## Scratch Directory

`.tmp/` at the repo root is the canonical scratch directory (gitignored, see `.gitignore:31`). Use it for:

- Diff payloads passed to Gemini/Codex CLI reviewers (e.g. `.tmp/factory-review-118.patch`).
- Prompt files piped to external reviewers (e.g. `.tmp/codex-prompt.txt`).
- One-off Rust syntax/API check snippets.

**Never drop scratch files at the repo root unprefixed** (`./test.rs`, `./scratch.rs`, etc.) — they show up as untracked and pollute the working tree. `mkdir -p .tmp` is idempotent.

Gemini's CLI sandbox restricts reads to the project root and project-local temp dir, so `/tmp/...` paths are rejected with "Path not in workspace" — workspace artifacts shared with Gemini MUST live under `.tmp/`. Codex is more permissive but use `.tmp/` for consistency.

## MCP Tools Available

### Memory (Knowledge Graph)
Use the memory tools to maintain persistent notes about this codebase:
- **Store** architectural decisions, patterns, conventions, and gotchas as entities
- **Retrieve** relevant memories before major work to inform your approach
- Entity types to use: `Module`, `Convention`, `Decision`, `Gotcha`, `Pattern`, `Dependency`
- Create relations between entities (e.g., `AuthModule DEPENDS_ON DatabaseModule`)

When you discover something important about this codebase that would be useful to remember across sessions, store it. Keep it up to date and timestamp learnings so we can review old knowledge and either prune it or mark it as still valid.

### rust-analyzer
Use rust-analyzer tools for accurate Rust code intelligence:
- `get_hover` - Get type info and docs for symbols
- `find_definition` - Jump to where something is defined
- `find_references` - Find all usages of a symbol
- `get_diagnostics` - Get compiler errors/warnings for a file

Prefer this over guessing at types or searching manually.

Use for refactoring tasks that need to understand code structure across multiple files.
