# Entity-cap contract (#211) — implementation plan

**Status: S3 DONE — READY FOR S4.** Design LOCKED (D1–D17); codex constrained
design-review **GO** (6 rounds, §8). **S3 landed** (2026-07-04) the fringe lanes:
the fluid node mint is fallible (`FluidNodeGraph::add_node -> Option`, the `.expect()`
gone), the standalone fluid `commit_inner` arms (node/tank/source/connect/remove/
disconnect) + the direct-`Universe` fluid APIs (`add_fluid_network`, `insert_fluid_network`
explicit-id guard, `connect_factory_fluid_ports` up-front 2-node/2-network pre-check) are
guarded, the universe segment-id lane (`AddSegmentError::IdSpaceExhausted` +
`insert_segment` NONE-reject), the detached-`Segment` lane (constructor `assert!`s +
`insert_segment_internal` attach check via `Segment::first_over_cap_container`), and the
D17 demotions (`fluid_tanks_mut`/`fluid_sources_mut` → `pub(crate)`, `fluid_node_graph_mut`
**removed** — zero callers). **No version bump** (PROTOCOL 46 / SAVE 40 / SPATIAL 40
unchanged); 25 parity goldens byte-identical, full gate green. See the S3 note in §8.
**S1 landed** (2026-07-04) the capacity substrate:
`SEGMENT_LOCAL_ID_CAP` + `EntityKind` in `factory-types`; per-container `has_capacity()`;
`debug_assert!` backstops in every u16 append branch + both fluid-network allocate paths;
`Segment::entity_counts() -> SegmentEntityCounts`. Zero behaviour change; goldens unmoved.
**S2 landed** (2026-07-04) the mutation-ingress guard + wire + facade — the `commit_inner`
add arms pre-check headroom (`MutationError::EntityCapExceeded { kind }`), the structured
wire surface (`SegmentMutationErrorKind::EntityCapExceeded { kind }` + the per-op
`OperationFailureInfo.detail`), `PROTOCOL_VERSION` 45→46, and the `segment_entity_counts`
facade. Byte-identical below cap (25 parity goldens unmoved). See the S2 note in §8 for the
as-built scope (the standalone-fluid-entity arms — nodes, networks, tanks, sources — stay for
S3, since their direct-`Universe`-API twins are S3/D15). **S1 correction (still current):**
the re-anchor pass had **inverted** the `SlotBankId`/`SlotId` widths — `SlotBankId` (the bank
row) is **`u16`** (cap-subject, `EntityKind::SlotBank`, guarded in S2), and `SlotId` (the
per-bank slot) is the **`u32`** cap-exempt id. Cite anchors are function names first, line
numbers second; if lines drift under parallel work, re-anchor by the named functions. Ruling
(user, 2026-07-02): the segment-local entity cap is a **gameplay-visible typed-error
contract** — loud errors on every id-minting path, queryable headroom, **no avoidance
machinery** (no id widening, no auto-spillover, no cap raise).

## 1. Problem

Segment-local id spaces are u16 with `u16::MAX` reserved as the `NONE` sentinel → **65,535
usable slots (indices 0..=65,534) per entity type per segment**. Append branches mint
unchecked — `FactoryArrays::add` appends `FactoryId::new(idx as u16)` with no bound
(`production/factory.rs:998-1001`): the 65,536th concurrent factory mints the `NONE`
sentinel; the next wraps to index 0 in release. Silent corruption. Every tombstoned
container has the same shape (§3). Only `FluidNodeGraph` handles exhaustion deliberately —
with a **panic** (`reuse_or_mint_node`, `fluid/node_graph.rs:259`). The universe lane
has the same wrap: `add_segment` mints `SegmentId::new(next_segment as u16, 0)` unchecked
(`world/orchestrator.rs:775`), and `insert_segment` (`:790`) accepts `index == u16::MAX`
(`SegmentId::NONE` collision). Headroom is unreadable: `Segment::factory_count()` returns
raw `len()` **including tombstones**; live counts are exposed nowhere, and the client
facades have no count accessors at all.

## 2. Locked design decisions

- **D1 — cap constant.** `pub const SEGMENT_LOCAL_ID_CAP: usize = u16::MAX as usize`
  (65,535) in `factory-types`, doc'd as "usable slots; `u16::MAX` is the `NONE` sentinel
  across `define_simple_id` types".
- **D2 — `EntityKind` lives in `factory-types`** with rkyv derives, shared by the core
  error and the wire variant (protocol already depends on core/types; a types-leaf enum
  avoids a parallel wire twin). Variants (core families only, matching the post-#212
  vocabulary): `Factory, Belt, Router, Storage, ConnectionBuffer, SlotBank, PowerBuffer,
  FluidConsumerBuffer, FluidProducerBuffer, FluidTank, FluidSource, FluidNode,
  FluidNetwork`. No `Ghost` — see D11. Verified: no existing enum fits (`FailureKind` at
  `mutation.rs:4841` is Direct/DependencyFailed classification, not entity families;
  re-verified absent at `782dfd6`). **S1 confirmed** all 13 variants map 1:1 onto the u16
  minting containers, `SlotBank` included (`SlotBankId` is `u16` — see the D11 correction).
- **D3 — enforcement point: the `commit_inner` op arms** (`world/mutation.rs:2927`). All
  batch-mutation add paths funnel there (imperative batches, closure form,
  `SegmentBuilder` → mutation specs, wire-op apply; see `compiled-mode.md` §Mutation
  hook). Failures are **per-op** (`MutationError::EntityCapExceeded { kind: EntityKind }`
  → `CommitFailures`); the batch continues; the segment stays valid. (The non-batch
  ingresses are D15/D16.)
- **D4 — validate-before-mutate per arm.** Multi-mint arms pre-check **all** their mints
  before touching state — no partially-applied op. The error names the **binding type**
  (connection buffers run ~2× factories and hit the cap first).
- **D5 — container surface: inherent methods, no trait.** Each minting container gains
  `has_capacity(&self) -> bool` and `live_count(&self) -> usize`. Contract is uniform
  (`has_capacity ⇔ !free_list.is_empty() || len < SEGMENT_LOCAL_ID_CAP`;
  `live_count = len − tombstones`); the derivation is container-local (most have
  `free_list: BTreeSet<u16>` + `dead_count`; belts/storages derive from their own
  tombstone mechanism — S1 implements per container). No trait: callers are per-arm and
  concrete; a trait adds nothing.
- **D6 — backstops:** plain `debug_assert!(idx < SEGMENT_LOCAL_ID_CAP)` inside **every**
  append branch (NOT `sanity-check`-gated — must fire in all debug/test builds). Catches
  any future non-ingress caller.
- **D7 — wire error: structured variant.** `SegmentMutationErrorKind::EntityCapExceeded
  { kind: EntityKind }` (`factory-protocol/src/mutation.rs:901` enum) →
  **`PROTOCOL_VERSION` 45→46** (45 = post-#212 P4). The no-bump alternative (fold into
  `InvalidOperation { reason: String }`) is REJECTED: remote embedders need a structured
  kind for "entity limit" UI. **Landed (S2, user ruling 2026-07-04 — a hybrid, not the
  original single-variant plan):** the reject enum is only the *whole-request* surface, but
  a cap failure is a *per-op* apply failure — it lands in
  `AppliedSegmentMutation::operation_failures`, which carried a bare
  `OperationFailureInfo { reason: String, is_dependency_failure }`. So the reject-enum
  variant alone would be **dead on the actual failure path**. Resolution: keep the variant
  (the reject / client-side-pre-submit surface) AND add a per-op carrier
  `OperationFailureInfo.detail: Option<SegmentMutationErrorKind>`, populated **only** for the
  cap failure by the core→wire `operation_failure_detail` mapping (every other producer, and
  every dependency-cascade victim, stays `None`). The `reason` string is a diagnostic line,
  **not** a wire contract — assert on `detail`. Both shape changes ride the one 45→46 bump.
  (The originally-planned free-standing `MutationError → SegmentMutationErrorKind` conversion
  is subsumed by `operation_failure_detail`; there is no whole-request path that maps a core
  `MutationError` to the reject enum today.)
- **D8 — batch ordering stands.** The batch runs ADDS before REMOVES; same-batch removes
  free nothing for that batch's adds. Documented + tested as expected semantics — this
  ordering is load-bearing (#119 ABA tests). Do NOT "fix" it.
- **D9 — restore exempt; `insert_segment` validated.** Save/restore state was under the
  cap when written → `debug_assert` only. `insert_segment` gets a real
  `index == u16::MAX` rejection (explicit ids arrive via restore/resync; `NONE` collision
  must be unrepresentable).
- **D10 — headroom API.** `Segment::entity_counts() -> SegmentEntityCounts` (live counts
  for the D2 families + the cap constant); doc-comments on the raw `*_count()` accessors
  stating they include tombstones; a client-facade read (`segment_entity_counts(segment)`
  on the world-ref facade — none exists today, S2 adds it; mirrors hold the same arrays,
  so no wire change).
- **D11 — exemptions (verified, not hand-waved):** u32 id spaces are out of scope —
  power/world ids, the u32 **`SlotId`** (the per-bank slot id), and **`GhostId.sequence:
  u32`** (`factory-drone/src/construction/mod.rs` — per-segment u32 sequence + free-list +
  generations ⇒ practically inexhaustible; the ghost lane needs **no guard and no
  headroom accessor**). Cap-raise and avoidance machinery are out of scope by ruling.
  *(**Correction, S1 2026-07-04:** `SlotBankId` — the `SlotBankArrays` **bank row** id — is
  **`u16`**, NOT `u32`; the re-anchor pass inverted the pair. It IS cap-subject and is
  `EntityKind::SlotBank`. Only the per-bank `SlotId` is the `u32`, cap-exempt id. The slot
  **connection buffers** a bank references are u16 `ConnectionBufferId`s, guarded at the
  edge/reconnect minting arms per §3.)*
- **D12 — fluid node mints become fallible.** `reuse_or_mint_node`'s panic is replaced by
  a typed error propagated through the (already-fallible) mutation arms that mint nodes
  (`AddFluidNode`, `ConnectFluidInput/Output` implicit-node path) and the D15 direct
  APIs; the `should_panic` test (`mint_panics_when_id_space_exhausted`) becomes a
  typed-error test. Direct-API callers (`connect_factory_fluid_ports`) surface the same
  error through their existing `Result`s.
- **D13 — fluid-network lane: arm-level bounded pre-check; allocator seams stay
  infallible.** `NetworkIdAllocator::allocate` is infallible by design and stays so —
  instead, every op/API that can **materialize** fluid networks pre-checks a bounded,
  pre-mutation-computable worst case against `fluid_networks` headroom: node-add
  materializes exactly 1 (the singleton network); remove ≤ degree(node); disconnect ≤ 2
  (**S3 confirmed the exact bound is 1** — `disconnect_nodes` keeps `network_a` and mints
  only the split-off `network_b`); connect materializes 0 (merge). Two mint paths, both covered: the graph path via
  `FluidNetAlloc` (`node_graph.rs:38`) and the direct public path
  `Universe::add_fluid_network` (`fluid_api.rs:1582`) → `Segment::allocate_fluid_network`
  (`segment.rs:1123`), which gets the same typed check. `debug_assert!` backstops inside
  both allocate paths (D6). *(Reshaped in review round 1 — the original "guard
  FluidNetAlloc" could not surface a typed error through an infallible seam, and missed
  the second path.)*
- **D14 — universe lane.** `AddSegmentError::IdSpaceExhausted` (enum at
  `orchestrator.rs:96`): `add_segment` errors when `next_segment` would mint index
  ≥ `u16::MAX`; `insert_segment` rejects the `NONE` index per D9.
- **D15 — the direct fluid-API ingress family (review r2).** ***(Corrected, S3
  2026-07-04 — see the §8 S3 note.** The tree has since consolidated **most** of the
  APIs below onto `commit_segment_batch`→`commit_inner` via the "Delegates through
  `SegmentMutation::X`" shims, so the S2/S3 arm guard already covers them. The **only**
  genuine direct-to-segment bypasses that needed their own entry guard are
  `add_fluid_network`, `insert_fluid_network` (explicit-id), and
  `connect_factory_fluid_ports`. `attach_fluid_input_to_network` is **mint-free** (attaches
  an existing buffer to an existing network) → no guard. The r2 list below is the
  pre-consolidation snapshot.)*** D3's funnel claim does NOT
  hold for fluid: the public `Universe` fluid APIs route directly to the segment,
  bypassing `commit_inner` (`world/fluid_api.rs`): `add_fluid_network` (`:1582`),
  `add_fluid_node`, `connect_fluid_nodes`, `add_tank`, `add_passive_fluid_source`,
  `attach_passive_fluid_source`, `connect_fluid_input` / `connect_fluid_output`
  (implicit-node mints at `:1322`/`:1402`), `connect_factory_fluid_ports` (`:2425` —
  mints **2 nodes + 2 singleton networks** at `:2443,:2449` before merging),
  `attach_fluid_input_to_network`. Each minting API pre-checks its FULL worst-case mint
  set **before any mutation** (typed error from the existing `Result` surface; **zero
  partial materialization**). **Insert-with-explicit-id rule (review r4):** APIs that
  *install* a caller-supplied local id — `Universe::insert_fluid_network`
  (`fluid_api.rs:1597` → `Segment::insert_fluid_network` `segment.rs:1105`,
  `DenseMap::insert`), and any future `insert_*` — validate
  `index < SEGMENT_LOCAL_ID_CAP` (rejects the `NONE` sentinel and over-cap installs)
  with a typed error, mirroring `insert_segment`'s D9 check. S3's sweep includes
  `git grep "pub fn insert_" -- crates/factory-core/src/world/`. S3 owns the family
  audit + guards. Fluid node⇒network coupling: `add_node` returns
  `(FluidNodeId, FluidNetworkId)` — every node add also mints a singleton network
  (`node_graph.rs:232`).
- **D17 — the raw `&mut Segment` accessor lane and the contract boundary (review r5).**
  `Universe::segment` exposes `Arc<Mutex<Segment>>`, and public `_mut` accessors reach
  raw container `add`s outside every guarded ingress. Resolution in two parts:
  (1) `Segment::fluid_tanks_mut` / `fluid_sources_mut` (`segment.rs:1156,1166`) are
  **core-internal only** (verified: no users outside `factory-core`) → **demote to
  `pub(crate)`** in S3, closing that route with zero churn; S1's sweep additionally greps
  `pub fn \w+_mut` on `Segment` and classifies every public `&mut` container accessor
  (demote if internal-only, else addon-seam). **S1 sweep result (2026-07-04):**
  `fluid_tanks_mut`/`fluid_sources_mut` — core-internal → demote (confirmed).
  **`fluid_node_graph_mut`** (reaches `FluidNodeGraph::add_node`, a u16 mint) — **no callers
  found anywhere → S3 REMOVED it** (not just demoted — zero callers; core takes a disjoint
  field borrow of `self.fluid_node_graph` directly). `port_state_mut` — addon substrate seam (external `factory-drone` users) →
  keep + D6 backstop, narrowing is #159. `belts_mut` (→`&mut Vec<Belt>`) — **out of cap
  scope**: the AoS `belts` Vec mints no `BeltId` (the id authority is `belt_sleep_arrays`);
  `port_power_parts_mut` / `fluid_network_mut(id)` are not container-`add` reaches. (2) `port_state_mut` (`segment.rs:1059`) →
  `SegmentPortState`'s slot-bank surface (`port/segment_state.rs`) is the **addon
  substrate seam** (used by `factory-drone`; part of the spatial-boundary architecture)
  and CANNOT be demoted — it stays backstopped by the D6 `debug_assert!`s, and narrowing
  it is **GH #159's** existing remit (file-don't-fold: residual comment posted on #159 at
  plan time). **Contract boundary, stated explicitly (goes into the S4 distill):** the
  typed-error contract covers the *sanctioned mutation ingresses* — `commit_inner` arms,
  the direct fluid APIs (D15), insert/attach lanes (D9/D14/D16), and constructors (D16).
  The raw addon seam is internal surface: loud in debug via D6, out of the release-typed
  contract until #159 narrows it.
- **D16 — the detached-Segment construction lane (review r3).** `Segment::with_id` /
  `Segment::new` (`world/segment.rs:658,821`) are public constructors taking
  caller-supplied collections (`Vec<Belt>`, `FactoryArrays`, `RouterArrays`,
  `Vec<Storage>`, `ConnectionBufferArrays`); the internal
  `belt_sleep_arrays.add`/`storage_arrays.add` loops wrap past the cap. No external crate
  calls direct segment adders (verified — builders go through the mutation path), so the
  minimal two-layer fold, no fallibility churn: (1) release-mode `assert!` (NOT
  `debug_assert!`) in `with_id`/`new` that every supplied collection is ≤ cap — loud at
  the corruption point, cold path; (2) **typed** validation in `insert_segment_internal`
  (`orchestrator.rs:806`) — a new `AddSegmentError::EntityCapExceeded { kind }` rejecting
  attachment of any over-cap container (O(#containers) `len` reads; covers `with_id` and
  every other route into a `Universe`, present and future). Restore stays exempt-by-
  construction (D9) but flows through the same check for free.

## 3. Op → mint map (complete; review-verified; re-anchored at `782dfd6`)

Every id-minting `commit_inner` arm and what it mints. This table IS the S2 worklist.

| Op arm | Mints | Anchors |
|---|---|---|
| `AddFactory` (`mutation.rs:2094`) | `FactoryId` ×1 + `ConnectionBufferId` ×N (N = max(io, recipe slots); `allocate_input_item`/`allocate_output_item`, `:5337`+) + `FluidConsumerId`/`FluidProducerId` ×M from `FactoryFluidParams` | `factory.rs:967`; `buffer.rs` allocate fns; `fluid/buffers.rs` add_consumer/add_producer |
| `AddStorage` (`:2099`) | `StorageId` ×1 | `add_storage_to_segment`, `:5412` |
| `AddEdge` (`:2104`) | `BeltId` ×1 (`Segment::add_belt` → `BeltSleepArrays::add`, `segment.rs:960`) + **endpoint buffers minted by endpoint resolution**: `allocate_buffer_for_node` (slot-bank slot buffers, `port/slot_bank.rs:1263,1278`) and router stacks when preallocation is exhausted (`claim_preallocated_buffer` → `unwrap_or_else(allocate_*_stack)`) | factory endpoints reference existing buffers — no mint. Pre-count = belt + worst-case endpoint allocations from *current* preallocation state |
| `ReconnectEdge` / `connect_dangling_end` (**added in review r1**) | endpoint buffers via `allocate_buffer_for_node` + router-stack fallback mints | `apply_resolved_reconnect`, `mutation.rs:7601` (`:7632` fallback) |
| `AddRouter` (`:2109`) | `RouterId` ×1 + stack `ConnectionBufferId`s ×Σ(spec port counts) — **pre-allocated at add**, stored in `RouterArrays::preallocated_buffers` (**corrected in review r1**) | `add_router_to_segment`, `:5764` (stack alloc `:5785`) |
| `AddPowerBuffer` (`:2116`, new in #191) | `PowerBufferId` ×1 | `power_buffer_arrays.add(capacity, charge_rate)`, `:3048`; container `power/power_buffer.rs` |
| `AddSlotBank` (`:2219`; **was `AddStation` pre-#212**) | `SlotBankId` (**u16 bank row** — S1 correction; cap-subject, `EntityKind::SlotBank`) ×1 — slot connection buffers are minted by edge/reconnect endpoint resolution, not here (**corrected in review r1**) | `add_slot_bank_to_segment`, `:5447`; `SlotBankArrays::add`, `port/slot_bank.rs:820`, unchecked `u16` append at `:847`. **S2 guards the arm**: pre-check `slot_banks().has_capacity()` before the add; also verify the `factory_spatial::TransportSeed` consumer seed stays mint-free |
| `AddFluidNode` (`:2226`) | `FluidNodeId` ×1 **+ singleton `FluidNetworkId` ×1** (node⇒network coupling, **corrected in review r2**) | `add_node`, `node_graph.rs:232`; `reuse_or_mint_node` `:259` |
| `ConnectFluidNodes` (`:2237`) | **no mints** — connect = merge (may release a network) (**corrected in review r2**) | shared macro `utils/node_graph.rs` |
| `RemoveFluidNode` / `DisconnectFluidNodes` (**added in review r2**) | fresh `FluidNetworkId`s via component recompute: remove ≤ degree(node), disconnect = **1** (S3 confirmed: `disconnect_nodes` keeps `network_a`, mints only the split-off; the r2 "≤ 2" was conservative) | `remove_node` → `recompute_networks_for_components_returning_ids`, `node_graph.rs:301`; `disconnect_nodes`, `utils/node_graph.rs:218` |
| `AddTank` (`:2251`) | `FluidTankId` ×1 | `tanks.rs` add (free-list) |
| `AddPassiveFluidSource` (`:2262`) | `PassiveFluidSourceId` ×1 | `sources.rs` add (free-list) |
| `ConnectFluidInput` (`:2292`) / `ConnectFluidOutput` (`:2306`) | `FluidConsumerId`/`FluidProducerId` + **implicit `FluidNodeId` + singleton `FluidNetworkId`** on the implicit-node path | `fluid/buffers.rs` add_consumer/add_producer; implicit mints `fluid_api.rs:1322,1402` |
| **Recipe ops `Resize`/`ResizeFluid`** | grow mints `ConnectionBufferId`s / fluid buffer ids (easy to miss — not an `Add*` op) | allocate cluster at `mutation.rs:8434-8512` |
| **Direct fluid APIs (D15, added in review r2)** | per-API worst-case sets; `connect_factory_fluid_ports` = 2 nodes + 2 networks. **S3: only `add_fluid_network` / `insert_fluid_network` / `connect_factory_fluid_ports` genuinely bypass `commit_inner`** — the rest funnel through the batch shims (arm guard covers them) | `fluid_api.rs` family, see D15 |
| **Detached-Segment constructors (D16, added in review r3)** | caller-supplied collections appended via `BeltSleepArrays::add`/`StorageArrays::add` loops | `Segment::with_id`/`new`, `segment.rs:658,821`; guarded by constructor `assert!` + typed attach-time check in `insert_segment_internal` |

Out of the map by D11: ghost ops (u32 sequence), power/world u32 ids, and the per-bank
`SlotId` (u32). **NB `SlotBankId` (the bank row) is `u16` and in-scope** — `EntityKind::SlotBank`
(S1 correction; the re-anchor pass had it as u32-exempt).
**S1 closes the sweep**: `rg "::new\(\s*\w+\s+as u16" crates/factory-core/src crates/factory-drone/src`
+ audit every container in `storage-strategies.md`'s inventory + grep `pub fn \w+_mut` on
`Segment` (D17 classification); any newly-found mint site gets a row here and an arm
guard in S2.

## 4. Session breakdown (one Opus session ≈ one commit, each ends green through the full pre-commit gate)

**S1 — capacity substrate (no behavior change). ✅ LANDED 2026-07-04** (sweep + SlotBank
correction folded; see the status header + §8 S1 note).
`factory-types`: `SEGMENT_LOCAL_ID_CAP` + `EntityKind` (rkyv derives). `factory-core`:
`has_capacity()`/`live_count()` on the §3 containers (+ `FluidNodeGraph` node headroom +
the two fluid-network allocate paths); `debug_assert!` backstops in every append branch;
`Segment::entity_counts()`; raw-vs-live doc-comments; run the §3 sweep (incl. the D17
`_mut`-accessor classification) and update the map if anything surfaces. Tests: accessor
unit tests at boundary states (crate-internal construction in `src/tests/<domain>/`),
reuse-vs-append `has_capacity` truth table.
Acceptance: zero behavior change (full test suite green unchanged; no golden movement).
Commit: `feat(#211): S1 — capacity substrate (cap const, EntityKind, live-count/has-capacity, debug_assert backstops)`.

**S2 — core ingress guard + wire + facade. ✅ LANDED 2026-07-04** (see the §8 S2 note
for the as-built scope + wire-shape decision).
Per-arm pre-checks in `commit_inner` per §3 (incl. recipe-resize and the multi-mint
counting for `AddFactory`/`AddEdge`/`AddRouter`; verify the `AddSlotBank` seed stays
mint-free); `MutationError::EntityCapExceeded`; wire variant + conversion +
`PROTOCOL_VERSION` 45→46; facade `segment_entity_counts`. Tests: per-arm boundary
failure (typed, per-op, batch continues), multi-mint atomicity (op needing 3 buffers with
2 remaining → whole op fails, nothing minted), adds-before-removes semantics, wire
round-trip of the new variant, failure reaches `operation_failures`. Acceptance:
below-cap behavior bit-identical (parity binary run explicitly, no re-record). Commit:
`feat(#211): S2 — entity-cap guard at the mutation ingress (PROTOCOL 46)`.

**S3 — fringe lanes: fluid nodes/networks (both ingresses), segment ids, construction round-trip. ✅ LANDED 2026-07-04** (see the §8 S3 note for the as-built findings + the construction-test resolution).
D12 fluid-node fallible mint (replace the `should_panic` test); D13 arm-level bounded
network pre-checks (corrected bounds, pitfall 14); **D15 direct fluid-API family audit +
entry guards** (zero-partial-materialization tests, e.g. `connect_factory_fluid_ports` at
networks-cap−1 → typed error, no nodes/networks leaked; insert-with-explicit-id
validation); D14 `AddSegmentError::IdSpaceExhausted` + `insert_segment` NONE-rejection;
**D16 detached-Segment lane** (constructor `assert!`s + typed `insert_segment_internal`
attach check + tests); **D17 raw-accessor lane** (demote `fluid_tanks_mut`/
`fluid_sources_mut` to `pub(crate)`; act on the S1 classification; #159 residual comment
already posted at plan time).
Construction integration test: a construction drone's born-config Add against a full
segment fails at apply and lands in the **existing** `GhostBuildFailed` surface (no new
spatial wire variant expected; if one proves necessary, bump `SPATIAL_PROTOCOL` and note
here). Acceptance: all lanes typed, no panics reachable via public API. Commit:
`feat(#211): S3 — fluid/segment-id cap lanes + construction full-segment round-trip`.

**S4 — matrix closure + distill + prune.**
Remaining §6 rows; final sweep re-run proving no unchecked mint remains; docs distill —
capacity-contract paragraph into `architecture.md` (hierarchy section), `api-guide.md`
quick-ref, `id-generation.md` (the `NONE` sentinel is *why* the cap is 65,535; include
the D17 contract-boundary statement); update the #210 umbrella "Decided so far";
**prune this plan**; close #211. Commit:
`feat(#211): S4 — cap test matrix + capacity-contract distill; prune plan`.

## 5. Executor pitfalls (read before starting any session)

1. **Off-by-one:** cap = 65,535 usable (indices 0..=65,534). Check `len < u16::MAX as usize`
   before append; the 65,535th entity (index 65,534) must SUCCEED; the 65,536th fails.
2. **Adds-before-removes is load-bearing** (#119 slot-reuse ABA tests) — do not reorder or
   special-case; a same-batch remove not freeing headroom is *correct*.
3. **Pre-count multi-mint arms** (factory buffers from the spec's recipe/io shape; edge
   endpoint buffers incl. slot-bank slot buffers; router-stack fallbacks) **before any
   mutation** — no partial arm.
4. **Recipe `Resize`/`ResizeFluid` mint buffers** — not `Add*`-named; easy to miss.
5. **Never gate the free-list reuse branch** — reuse at cap must keep working (test it).
6. **Compiled segments decompile before ops apply** (non-empty batch → `TopologyChanged`)
   — a cap failure after decompile is fine; do not special-case.
7. **The pre-commit gate skips the parity binary** — run
   `cargo nextest run --all-features -E 'binary(parity)'` on S2. Expectation: byte-identical,
   NO golden re-record. If goldens move, the guard changed below-cap behavior — a bug.
8. **Belts have two parallel containers** (`belts: Vec<Belt>` + `BeltSleepArrays`); the id
   authority is `BeltSleepArrays::add` — guard the arm, keep the Vec sync untouched.
9. **Hot loop untouched** — checks live in mutation apply only; nothing in `run()` paths.
10. **The tree may carry parallel-session work** — rebase first, re-anchor by function
    name, never assume the plan's line numbers.
11. **`debug_assert!` plain, not `sanity-check`-gated** (backstops must fire in every
    debug/test build).
12. **Ghost lane is exempt by design** (u32 sequence, D11) — do not add a ghost guard or
    accessor; the construction test exercises the *core* AddFactory guard through
    the bridge, not a ghost-side check. **(S3: covered by transitivity — a core test proves
    cap→`operation_failures` under the Scheduled/born-config commit context, and the
    pre-existing `construction_ghost_failed_add_tears_down_symmetrically_two_clients` proves
    any per-op-failed born-config Add→`GhostBuildFailed{AddFailed}`+symmetric teardown.
    `GhostBuildFailed` IS wired (factory-server); no new spatial wire variant.)** NB (S1
    correction): `SlotBankId` (the **bank row**)
    is **u16 and cap-guarded** (`EntityKind::SlotBank`); only the per-bank **`SlotId`** is
    the u32 exempt id. The bank's slot *connection buffers* are separately u16-guarded.
13. **Router buffer preallocation vs edge claims:** `AddRouter` mints Σ(spec port counts)
    stack buffers up front; edge/reconnect arms **claim** preallocated buffers first and
    allocate only on exhaustion. The edge-family pre-check must count worst-case *new*
    allocations from the router's current preallocation state (readable pre-mutation).
14. **Fluid-network materialization is op-shaped** (D13): node-add = +1 (singleton),
    remove ≤ degree, disconnect = **1** (S3-confirmed; r2's "≤ 2" was conservative),
    connect = 0 — compute the bound per arm before mutating; do NOT make the allocator
    seam fallible.
15. **SOME fluid direct APIs bypass `commit_inner`** (D15) — **S3: only three do**
    (`add_fluid_network` / `insert_fluid_network` / `connect_factory_fluid_ports`); the rest
    funnel through the batch shims, so the arm guard covers them. For the three, guards go at
    the `fluid_api.rs` entry points, pre-checking the FULL mint set (e.g.
    `connect_factory_fluid_ports` = 2 nodes + 2 networks) so a cap failure leaves zero
    partial materialization.

## 6. Test matrix

| Family | Cases |
|---|---|
| Arrays boundary (per §3 container) | 65,535th succeeds (index 65,534); 65,536th → typed failure; no id ever equals `NONE` |
| Free-list at cap | container at cap with tombstones → add succeeds via reuse, generation bumps |
| Multi-mint atomicity | `AddFactory` short on buffer headroom → whole op fails, nothing minted, batch continues |
| Batch ordering | remove+add at cap in one batch → add fails (documented D8 semantics) |
| Fluid | node mint at cap → typed error (replaces `should_panic`); network materialization at cap per op shape (add/remove/disconnect); direct-API zero-partial-materialization (`connect_factory_fluid_ports` at networks-cap−1 → error, nothing leaked); implicit-node path errors typed; `insert_fluid_network(NONE)` and over-cap explicit ids rejected typed (r4) |
| Universe lane | `add_segment` at 65,535 mints → `IdSpaceExhausted`; `insert_segment(index==u16::MAX)` rejected; over-cap detached segment → typed `EntityCapExceeded` at attach (D16); constructor `assert!` fires on over-cap collections |
| Wire | round-trip the `EntityCapExceeded { kind }` reject variant **and** `OperationFailureInfo.detail`; `operation_failure_detail` maps only the cap error (all else `None`); failure lands in `operation_failures` with structured `detail` (assert on `detail`, not the reason string) |
| Construction | born-config Add vs full segment → `GhostBuildFailed`, conservation intact |

Boundary construction is crate-internal (`src/tests/<domain>/`, per
`test-organization.md`) — fill via direct arrays access or loop-add (60k builder adds
measured ≈ 2.3s; keep boundary tests at the arrays level for speed).

## 7. Versions / parity / gates

`PROTOCOL_VERSION` **45→46 ✅ (S2 landed)** — the `SegmentMutationErrorKind::EntityCapExceeded`
variant + the `OperationFailureInfo.detail` field reshape the `AppliedSegmentMutation` /
`SegmentMutationRejected` rkyv archives. **No core `SAVE` bump** (no state-shape change; SAVE
is 40 post-#212). `SPATIAL_PROTOCOL` unchanged at 40. **S3 added no wire/save change** — the
new `FluidNodeError::EntityCapExceeded` / `AddSegmentError::{IdSpaceExhausted, EntityCapExceeded}`
variants are in-process only (neither type is rkyv-serialized) — so PROTOCOL stays 46 / SAVE 40 /
SPATIAL 40. Parity: **S2 and S3 both confirmed byte-identical** (25 goldens unmoved, parity binary
run explicitly under `--all-features` per pitfall 7). Perf: one branch per add op on the mutation
path (cold path).

## 8. Coordination / review

- **Sequencing: RESOLVED.** #212 (generic Slot) landed and closed 2026-07-03
  (`AddStation`→`AddSlotBank`, `drone/`→`port/`, `SegmentStationArrays`→`SlotBankArrays`;
  ids `StationId`→`SlotBankId` (**u16** bank row) and `StationSlotId`→`SlotId` (**u32** per
  slot), `StationSpec`→`SlotBankSpec{config, seed}`; PROTOCOL 45 / SAVE 40 / SPATIAL 40).
  The §8 re-anchor checklist was run against `782dfd6`: §3 rows renamed + line-refreshed,
  D2's variant is `SlotBank`, protocol slot is 46. **The re-anchor pass mis-stated the
  bank-row id as `u32`** (it stays `u16` — #212 was byte-identical/rename-only and did not
  widen it); **S1 caught and corrected this** (see the status header + the S1-execution
  note below). #212 was rename-only — the review verdict stands, no re-review.
- **Review history:** codex constrained design-review (per `docs/claude/design-review.md`),
  gpt-5.5 high effort. **Round 1 (2026-07-03): NO-GO, 5 BLOCKING** — all verified real vs
  HEAD and folded: (1) `AddRouter` also mints per-spec-port stack buffers; (2)
  `ReconnectEdge`/`connect_dangling_end` mint path missing from the map; (3) slot-bank
  slot buffers mint at endpoint resolution, not the bank-add arm; (4)
  `Universe::add_fluid_network` is a second network mint path bypassing `FluidNetAlloc`;
  (5) infallible `NetworkIdAllocator` couldn't surface a typed error → D13 reshaped to
  arm-level bounded pre-checks. **Round 2 (2026-07-03): NO-GO, 2 BLOCKING** — both
  verified vs HEAD and folded: (1) network minting happens on node-add (singleton per
  node) and remove/disconnect (component recompute), NOT connect — §3 rows + D13 bounds
  corrected, `RemoveFluidNode`/`DisconnectFluidNodes` rows added; (2) the **direct
  fluid-API family bypasses `commit_inner`** (`connect_factory_fluid_ports` mints 2 nodes
  + 2 networks mid-path) → new D15: entry-point guards with full-set pre-checks, zero
  partial materialization. **Round 3 (2026-07-03): NO-GO, 1 BLOCKING** — verified vs HEAD
  and folded: public `Segment::with_id`/`new` accept caller-supplied over-cap collections
  and wrap in the constructor append loops → new D16 (release `assert!` in the
  constructors + typed `AddSegmentError::EntityCapExceeded` at `insert_segment_internal`
  attach). **Round 4 (2026-07-03): NO-GO, 1 BLOCKING** — verified vs HEAD and folded:
  `Universe::insert_fluid_network` installs a caller-supplied id (can install the `NONE`
  sentinel) → D15 gains the general **insert-with-explicit-id rule** (validate
  `index < cap`, typed; sweep for `pub fn insert_*`). **Round 5 (2026-07-03): NO-GO, 1
  BLOCKING** — verified vs HEAD, resolved as new D17: raw public `&mut Segment` container
  accessors bypass the ingresses; `fluid_tanks_mut`/`fluid_sources_mut` are core-internal
  → demoted `pub(crate)`; `port_state_mut` is the addon substrate seam → D6 backstops +
  explicit contract-boundary statement, narrowing filed to **#159** (file-don't-fold; the
  issue already exists; residual comment posted at plan time). **Round 6 (2026-07-03):
  VERDICT GO** — r5 fold confirmed closed as scoped (demotions verified compilable, zero
  external users), no new fatal flaw, no remaining uncovered u16 mint/install path.
  Total: 10 BLOCKINGs found and folded across rounds 1–5; the §3 map + D13/D15/D16/D17
  are review-derived and verified against HEAD.
- **S1 execution (2026-07-04):** the substrate landed and the §3 sweep caught a re-anchor
  error the 6 review rounds missed — `SlotBankId` is `u16` (not `u32`, as D11/§3 stated),
  so `AddSlotBank` mints an **unchecked u16 bank row** subject to the cap. User ruled
  (2026-07-04) to treat it as the `u16` guarded family D2/D6/D10 already encode; D11/§3/§8
  + the status header corrected. **As-built substrate notes for S2:**
  - `live_count` (D5) maps to the pre-existing `TombstonedArrays::alive_count()` — no new
    method was added; `entity_counts()` and the guard arms should call `alive_count()`.
  - `has_capacity()` is **inherent per-container** (`!self.free_list.is_empty() ||
    self.generations.len() < SEGMENT_LOCAL_ID_CAP`), NOT a trait default: the 4 u32
    universe-level power arrays in `power_api.rs` share `TombstonedArrays`, so a
    `SEGMENT_LOCAL_ID_CAP`-keyed default would mis-cap them — this is *why* D5's "no trait"
    is right (the stated rationale differs but the conclusion holds).
  - `FluidNodeGraph` got `has_capacity()` + `alive_node_count()`; the node mint keeps its
    existing `.expect()` (adding a `debug_assert` there breaks the `should_panic` test —
    D12/S3 replaces the `.expect()` with the typed error).
  - Fluid-network headroom is arm-level (D13): `CAP - fluid_networks.len()`; `debug_assert!`
    sits at both allocate callers (`Segment::allocate_fluid_network`, `FluidNetAlloc::allocate`),
    NOT inside the generic `DenseMap` (u32 world/power maps share it).
  - `Segment::entity_counts() -> SegmentEntityCounts` (in `world/segment.rs`) has a field
    per family + `cap`, plus `get(EntityKind)` / `headroom(EntityKind)`. The client facade
    read (`segment_entity_counts`) is still S2.
- **S2 execution (2026-07-04):** landed the mutation-ingress guard, the structured wire
  surface, and the facade; full pre-commit gate green + 25 parity goldens byte-identical
  (no re-record). As-built notes for S3:
  - **Two gate helpers** in `world/mutation.rs`: `require_capacity(has_capacity, kind)`
    (single mint) and `require_capacity_for(live_count, mints, kind)` (multi-mint —
    `live + mints <= cap` is the *exact* gate: free-list reuse means available capacity is
    exactly `cap − alive_count`, so a shrink-then-grow resize uses
    `live − shrunk + grown <= cap`). All arms funnel through these two.
  - **Arms guarded (S2):** `AddFactory` (Factory + ConnectionBuffer×`max(recipe,io)` +
    FluidConsumer/Producer×|fluid io|), `AddStorage`, `AddSlotBank` (the u16 bank row — the
    seed verified mint-free), `AddPowerBuffer`, `AddRouter` (Router + Σ port stacks),
    `AddEdge` (Belt + endpoint buffers), `ReconnectEdge` (endpoint buffers), and the recipe
    `Resize`/`ResizeFluid`/`SetWithBuffers` (via the two `apply_resize_*_inner` helpers).
    `add_slot_bank_to_segment` / `add_router_to_segment` became fallible; `failed_slot_banks`
    / `failed_routers` are now `mut` so a cap-failed add cascades to a same-batch edge.
  - **Edge/reconnect endpoint counting** is read-only (no mint-then-count): `node_buffer_mints`
    (Port/Router→1, Storage/Factory→0) + a new `RouterArrays::has_preallocated_buffer`
    peek (a router endpoint mints only when its preallocated pool for the port is empty).
    An unresolvable ref counts 0 so the gate never pre-empts the normal resolution-error
    path (which mint-then-tombstones the belt to keep generation semantics).
  - **Scope split — standalone fluid entities stay for S3.** S2 guards only the
    *factory-intrinsic* fluid buffers (`FluidConsumerBuffer`/`FluidProducerBuffer` — minted
    solely via `AddFactory`/`ResizeFluid`, no direct-`Universe`-API ingress, so `commit_inner`
    is their sole gate). The **standalone** fluid families — `FluidNode`, `FluidNetwork`,
    `FluidTank`, `FluidSource` — are **NOT** guarded in S2: each has a direct-`Universe`-API
    twin (D15) and/or the panic-refactor (D12) / op-shaped-bound (D13) work, so guarding
    their `commit_inner` arm together with the direct API in one place (the shared
    `fluid_api.rs` helper) during S3's fluid-lane session avoids splitting one entity's cap
    contract across two sessions or double-guarding the shared helper. So `apply_tank_add`,
    `apply_passive_fluid_source_add`, `add_fluid_node_to_segment`, the fluid-node
    remove/disconnect arms, and `ConnectFluidInput`/`ConnectFluidOutput` (which mint an
    **implicit** node+network via `connect_fluid_*_to_segment`) all remain unguarded until
    S3. (Confirmed: `connect_fluid_input_to_segment` mints an implicit node at
    `fluid_api.rs`'s `fluid_graph_add_node` — so the connect-arm *is* a node/network lane.)
  - **Wire shape — user ruling (2026-07-04):** a hybrid, not pure-D7. Kept D7's
    `SegmentMutationErrorKind::EntityCapExceeded { kind }` (the whole-request reject surface,
    for embedders that pre-check headroom via `segment_entity_counts` and reject client-side),
    AND added a per-op carrier `OperationFailureInfo.detail: Option<SegmentMutationErrorKind>`
    populated **only** for the cap failure (via `operation_failure_detail` in
    `factory-protocol`; every other producer sets `None`). This closes the D7 gap the code
    exposed: cap failures are *per-op* apply failures → they land in `operation_failures`
    (which used a bare `reason: String`), so a bare reject-enum variant would never be
    populated on the actual failure path. Cascade discipline: a dependency victim of a
    cap-failed op keeps `detail: None` automatically (its own error isn't `EntityCapExceeded`).
    The `reason` string is a diagnostic line, **not** a wire contract — tests assert on
    `detail`, never on string text. Both shape changes ride the single `PROTOCOL_VERSION`
    45→46 bump; `SAVE`/`SPATIAL` untouched (40/40).
- **S3 execution (2026-07-04):** landed the fringe lanes; full pre-commit gate green + 25
  parity goldens byte-identical (no re-record), **no version bump** (PROTOCOL 46 / SAVE 40 /
  SPATIAL 40 all unchanged — S3 added only guards + in-process error variants, no wire/save
  shape change). As-built notes for S4:
  - **D12 (node fallible mint) — as chosen:** `FluidNodeGraph::reuse_or_mint_node` and
    `add_node` return `Option` (the `.expect()` panic is **gone**); `Segment::fluid_graph_add_node`
    is the single node-mint chokepoint returning `Result<_, EntityKind>` (network headroom
    checked first → `FluidNetwork`, then the node `Option` → `FluidNode`), so a node-add mints
    node+network atomically or nothing. The `should_panic` graph test became a `.is_none()`
    typed test.
  - **D15 line-refs were stale — most direct fluid APIs already funnel through `commit_inner`.**
    The plan listed a broad "bypass" family, but the current tree routes `add_fluid_node`,
    `add_tank`, `add_passive_fluid_source`, `connect_fluid_input/output`, `remove_fluid_node`,
    `connect/disconnect_fluid_nodes` through `commit_segment_batch` → `commit_inner` (the
    "Delegates through `SegmentMutation::X`" shims), so guarding the arm covers them. The
    genuine direct-to-segment bypasses were only **three**: `add_fluid_network`,
    `insert_fluid_network` (explicit-id), and `connect_factory_fluid_ports` (2 nodes + 2
    networks) — those got entry guards. `attach_fluid_input_to_network` was **confirmed
    mint-free** (attaches an existing buffer to an existing network) → no guard.
  - **Wire-visibility rule for the fluid arms:** cap failures must surface as the top-level
    `MutationError::EntityCapExceeded` (so `operation_failure_detail` populates the wire
    `detail`), NOT wrapped in `FluidNodeOperationFailed`. Arms whose mint helper returns
    `FluidNodeError` (the implicit-node connects) promote via a new
    `fluid_node_error_to_mutation` (`EntityCapExceeded` → top-level, else wrap); `expect_fluid_node_error`
    (the direct-API shim) maps the reverse (`MutationError::EntityCapExceeded` →
    `FluidNodeError::EntityCapExceeded`). A new `FluidNodeError::EntityCapExceeded { kind }`
    variant carries it for the direct APIs (in-process only — `FluidNodeError` is not rkyv,
    so no version bump).
  - **Disconnect network bound is exactly 1, not the plan's conservative "≤ 2".** `disconnect_nodes`
    keeps `network_a` and mints `network_b` only on a real split — so the arm pre-checks
    `fluid_networks_have_headroom(1)`. Remove uses `node_degree(node)` (one fresh network per
    surviving component, old network not credited — conservative).
  - **D17: `fluid_node_graph_mut` was REMOVED** (not just demoted) — the S1 sweep found zero
    callers anywhere; core takes a disjoint field borrow of `self.fluid_node_graph` directly.
    `fluid_tanks_mut`/`fluid_sources_mut` → `pub(crate)` (core-internal, confirmed).
  - **Construction round-trip — resolved WITHOUT a new heavy integration test.** The plan's
    "born-config Add vs full segment → `GhostBuildFailed`" is covered by **transitivity**, not
    a dedicated 65k-fill client-server test (which would be redundant + multi-second):
    (1) a new core test `entity_cap_guard_fires_under_scheduled_apply_context` proves an
    `EntityCapExceeded` lands in `operation_failures` under the **Scheduled** apply context
    (the exact born-config commit context — the bridge's
    `commit_segment_batch_paired_internal_scheduled` funnels through the same guarded
    `commit_inner`, ApplyContext-agnostic since the cap guard runs ahead of the retype gate);
    (2) the **pre-existing** `construction_ghost_failed_add_tears_down_symmetrically_two_clients`
    (factory-server integration) already proves *any* born-config `Add` with non-empty
    `operation_failures` → `ConstructionEvent::GhostBuildFailed { AddFailed }` (emitted at the
    handle-match teardown, `factory-server/src/lib.rs`, generic over `operation_failures`) +
    symmetric teardown. So a cap-failed born-config `Add` flows through the identical wired
    path. **`GhostBuildFailed` IS wired** (both `AddFailed` at teardown and `ScheduleFailed`
    at schedule) — the plan's premise held. **No new spatial wire variant needed**
    (`SPATIAL_PROTOCOL` stays 40, as the plan anticipated).
- Effort: S1 + S2 ≈ one session each; S3 + S4 ≈ one session each (S3/S4 may merge if S3
  runs short — merging is the executor's call at the S3 gate).

*Prune on completion: distill per S4, then delete this file (README convention).*
