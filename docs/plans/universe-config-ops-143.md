# Universe config-registry wire ops (#143) — implementation plan

**Status: P1 + P2 LANDED (2026-07-06), close-out (Fable) pending, Wave 1.** Pattern-following work
on the landed §6.4 universe-mutation lifecycle (design-of-record:
[`universe-mutation-audit.md`](../claude/universe-mutation-audit.md) +
[`server-roadmap.md`](../claude/server-roadmap.md) §6.4) — no separate
design-review round; the §4 locked decisions are challengeable at the landing
review. Two Opus sessions (P1 mechanism, P2 integration + docs).

Issue [#143](https://github.com/richkcho/factory-lib/issues/143), rescoped
2026-07-06 to the **core** slices only: slot-limit registry + stack-size
config. The transport-cost registry is spatial-resident post-#187; its ops
moved to [#145](https://github.com/richkcho/factory-lib/issues/145).

Grounded in code as of `9240057` (PROTOCOL 49 / SAVE 41 / SPATIAL 40).
File:line refs rot — re-verify anchors at session start with the greps in §7.

## 1. Problem

The slot-limit registry and stack-size config are mutable universe state with
**no wire coverage**: `Universe::{set,add}_slot_limit_config` /
`set_stack_size_config` are direct server-side APIs. Used at boot (before any
client connects) they're fine — the values ride `UniverseContext` at welcome.
Used **mid-session** they silently desync every connected client (the client's
copy never changes; per-world `state_hash` diverges on the next evaluation
that reads the config → resync loop). The consumer is server-side game logic
changing configs mid-session (the classic factory-game progression case:
research raises storage stack limits), plus closing the desync foot-gun the
direct APIs currently are in networked mode.

This lands the last **core**-tier rows of the §6.4 audit table (worlds
lifecycle #144 aside): `UniverseOp::{SetSlotLimitConfig, AddSlotLimitConfig,
SetStackSizeConfig}`, riding the landed server-origin lifecycle
(`schedule_server_universe_mutation` → `UniverseMutationScheduled` broadcast →
shared `apply_universe_op` body at `apply_at_tick` on server + every client).

## 2. Current-state code map

Lifecycle template (all landed; copy, don't reinvent):

- `UniverseOp` enum: `crates/factory-protocol/src/mutation.rs:673`
  (`#[non_exhaustive]` :672; rkyv + `PartialEq, Eq` derives :671). Variants
  today: `SetResearchCap` :685, `UpdateResearchBlocked` :715, `RemoveWorld`
  :743.
- `UniverseMutationScheduled { handle, apply_at_tick, op }` :754;
  `AppliedUniverseMutation { handle, apply_at_tick }` :781 — **no id-mappings
  field**, by design until a consumer needs one (:774-779).
- **Shared apply body** `apply_universe_op(universe, hook, op) ->
  UniverseOpOutcome` :805 — the single implementation both server
  (`factory-server/src/lib.rs:4761`) and client
  (`factory-client/src/mutation_pump.rs:531`) run. `is_client_mirror` gating
  precedent (server revalidates, client trusts): the `UpdateResearchBlocked`
  arm :846-854.
- Server schedule: `ServerSubsystem::schedule_server_universe_mutation`
  `factory-server/src/lib.rs:2177` (floor clamp :2184, handle alloc :2199,
  queue push :2208, universal broadcast :2219); `DedicatedServer` forwarder
  :1839. Server apply: `apply_pending_universe_mutations_impl` :4725
  (handle-sorted drain :4744). **The universe tier has no
  `Cancelled{ApplyFailed}` escalation** — `rejections` is hard-coded empty
  :4806; `UpdateResearchBlocked` stale-drops silently (mutation.rs:848-853).
- Client ingest `handle_universe_mutation_scheduled_inner`
  `factory-client/src/lib.rs:4599` (handle dedupe :4605); queue
  `world_mutations.rs:58`; drain `apply_scheduled_universe_mutations_impl`
  `mutation_pump.rs:518`, applied **first** in the apply order (lib.rs:2279).
- Late-joiner/resync replay of in-flight universe ops:
  `factory-server/src/lib.rs:3364-3371` (connect) and :3701-3708 (resync) —
  generic over the pending queue; new ops ride it with zero work.

The two config slices:

- Mutators: `Universe::set_slot_limit_config` `orchestrator.rs:2041` (id
  bounds check only, returns `bool`), `add_slot_limit_config` :2031 (mints
  `SlotLimitConfigId(configs.len())` — monotonic, no free list, no remove:
  `logistics/config.rs:208`), `set_stack_size_config` :2012 (pure field
  write). **All three are side-effect-free: no wake, no dirty-marking.**
- Types already fully rkyv-derived + `PartialEq` (`config.rs:29/115/194`) and
  already ride `UniverseContext` (`snapshot.rs:224/:226`; REPLACE apply
  `orchestrator.rs:2917-2918`) and `UniverseSnapshot` (`snapshot.rs:153/:156`)
  — **no wire-derive or context/save-shape work in this plan.**
- **Read semantics are live, not baked**: both configs are threaded by
  reference into `Segment::run(networks, stack_size_config,
  slot_limit_registry)` (`segment.rs:1844`) every tick; entities store only
  the `SlotLimitConfigId` (`storage.rs:54`) and resolve at point of use
  (`segment.rs:2013`, `buffer.rs:1910`, `storage.rs:717-766`,
  `belt_endpoints.rs:226`). A change is visible on an entity's **next
  evaluation** — which requires the entity to be **awake** (§4 D3). One
  exception: `output_stack_size_override: Option<u16>` (`buffer.rs:781`,
  `storage.rs:142-145`) is baked at creation and bypasses the global
  `StackSizeConfig`; entities created with `Some(n)` never observe a global
  change (documented, not changed, in this plan).
- Client caches store the **id** and re-resolve against the live registry
  (`storage_cache.rs:72-81`, `factory_buffer_state_cache.rs:50`,
  `render_view.rs:255`) — **no cache dirty-marking work needed.**
- Sanity hazard: under `--features sanity-check`,
  `Storage::sanity_check` debug_asserts `stack.item_count <=
  config.get(item)` against the **live** registry (`storage.rs:1139-1147`;
  buffer sibling `buffer.rs:490-496`), running after every `Segment::run`
  (`segment.rs:1875`). A slot-limit shrink below live occupancy panics dev
  builds. No assertion ties state to `StackSizeConfig` (shrink-safe).
- `ListenHost` forwarders: `add_slot_limit_config` exists
  (`factory-host/src/lib.rs:930`); `set_slot_limit_config`,
  `set_stack_size_config`, and `schedule_server_universe_mutation` are
  **missing** (client sidecar + `ServerSubsystem` halves both exist).

## 3. What this is NOT

- **No client-origin path.** Server-origin only, per the §6.4 default. Player
  intent (research screen) flows through embedder channels; server logic
  fires the op.
- **No `UniverseIdMappings`.** `AddSlotLimitConfig`'s minted id is
  deterministic in lockstep (len()-based mint + registries seeded from
  `UniverseContext` + single ordered apply stream); no wire mappings channel
  (§4 D4).
- **No transport-cost ops** (moved to #145), **no `AddWorld`/`AddWorldSegment`**
  (#144), **no config removal** (registry is add/update-only by design).
- **No runtime-setter surface** anywhere (construction-only config discipline
  is unaffected — these are *game-state* mutations riding the wire, not
  session config).

## 4. Design decisions (locked; challenge at landing review)

### D1 — Op surface

```rust
UniverseOp::SetSlotLimitConfig { id: SlotLimitConfigId, config: SlotLimitConfig }
UniverseOp::AddSlotLimitConfig { config: SlotLimitConfig }
UniverseOp::SetStackSizeConfig { config: StackSizeConfig }
```

Appended to the `#[non_exhaustive]` enum (PROTOCOL +1, §6). Payloads are the
existing config types verbatim — they already derive rkyv + `PartialEq` and
already ride the wire inside `UniverseContext`. Covers both mutators of the
slot-limit slice (audit rows: "both add and update exist") and the singular
stack-size slice as the audit's "flat `SetStackSizeConfig { config }`" shape.

### D2 — SetSlotLimitConfig is raise-only (v1 contract)

`SetSlotLimitConfig` applies only if the new config is a **per-item raise**:
for every item in the union of both configs' `per_item` keys plus the
defaults, `new.get(item) >= old.get(item)`. Implemented as
`SlotLimitConfig::is_raise_of(&self, old: &SlotLimitConfig) -> bool` on the
config type (natural owner; pairwise union walk over two sorted-by-key
`per_item` vecs + default comparison).

Why: a shrink below live occupancy trips the sanity-check debug_asserts
(`storage.rs:1139`, `buffer.rs:490`) — the assertions' premise is "inserts
respected the limit," which a legitimate shrink would break for every
existing over-limit stack. Weakening the assertions for everyone, or defining
clamp/spill semantics for over-limit stacks, is real design work with no
consumer; the gameplay case (tech raises limits) is raise-shaped. Shrink
support = future work (§10), unlocked by designing over-limit tolerance
explicitly.

Validation runs twice:
- **Schedule-time (best-effort UX)**: `schedule_server_universe_mutation`
  rejects an op whose `id` is out of registry bounds or whose config fails
  `is_raise_of` against the *current* registry value — the caller gets an
  error instead of a silently-dead op. Best-effort because a pending earlier
  `SetSlotLimitConfig` can change "current" before apply.
- **Apply-time (the deterministic authority)**: the shared
  `apply_universe_op` arm re-checks bounds + `is_raise_of` against the
  registry *at apply*; on violation it **no-ops with `tracing::warn!`
  identically on both peers** — the established universe-tier failure
  taxonomy (D5).

`SetStackSizeConfig` is unrestricted (no assertion ties state to it; shrink
only changes future pull batching). `AddSlotLimitConfig` validates nothing
(pure append). Both `Set*` arms also defensively no-op-warn on a config
containing a zero value (constructors `debug_assert!(value > 0)` at
`config.rs:38/124` — construction catches it server-side, but the apply body
is the last line and must not install a value that breaks the constructors'
invariant).

### D3 — Wake sweep on SetSlotLimitConfig apply (the one side effect)

The mutators are wake-free, and no wake path is keyed to config changes. A
raise that would unblock a **sleeping** producer (factory blocked on a full
output slot; belt blocked into a full storage) otherwise leaves it asleep
until an unrelated material event — a silent stall, the exact class
[`wake-correctness`] discipline exists for. Research solved this with the
derived `UpdateResearchBlocked` op carrying the wake; configs have no derived
detection, so the wake rides the apply arm directly:

- New `Universe::wake_slot_limit_config_consumers(id: SlotLimitConfigId)`:
  for each segment containing a storage or factory buffer citing `id`, wake
  **all factories and belts in that segment** (blanket per-affected-segment
  wake, composed from the existing per-entity wake seams — the same family
  `wake_research_factories` (`orchestrator.rs:1981`) uses; executor grounds
  the exact seam names, §7 grep). Rationale for blanket-over-precise: the op
  is rare and one-shot; computing the exact blocked-pusher set (factories →
  belts → storage targeting graph) buys nothing but complexity. A spuriously
  woken entity re-evaluates once and re-sleeps.
- Called from the `SetSlotLimitConfig` apply arm **after** the registry
  write, on **both** peers (shared body ⇒ same tick, deterministic;
  wake-order within the sweep must be id-ascending — iterate the SoA arrays
  in index order, never a HashMap).
- `AddSlotLimitConfig`: no wake (nothing cites the new id yet).
- `SetStackSizeConfig`: no wake — stack size never *blocks* (it sizes pull
  batches); there is no "sleeping because stack size is small" state.
  Documented in the op's rustdoc.

### D4 — AddSlotLimitConfig id contract: deterministic mint, read-after-apply

The minted `SlotLimitConfigId` is `configs.len()` at apply (`config.rs:208`).
Every peer applies the same ordered op stream against registries seeded in
lockstep from `UniverseContext`, so the id is identical everywhere without a
wire mapping — `AppliedUniverseMutation` stays payload-free (mutation.rs
:774-779's "add fields when a consumer needs them" note stands).

Caller contract (rustdoc on the op + the schedule helper): the id is
**readable after `apply_at_tick`** (query the registry), not at schedule
time. A segment op citing the new id (e.g. `AddStorage` with that
`slot_limit_config_id`) must be **submitted after the add applies** — the
server validates segment mutations against projected state, and the id
doesn't exist until then. No cross-batch-ref machinery for this family
(`UniverseIdMappings` stays empty, per the audit default).

### D5 — Failure taxonomy: silent deterministic no-op, no Cancelled

The universe tier has no `Cancelled { ApplyFailed }` escalation (server
`rejections` hard-coded empty, lib.rs:4806) and the precedent op
(`UpdateResearchBlocked`) already self-drops silently on stale state. The new
arms follow it: apply-time violations (D2) no-op with `tracing::warn!` on
both peers. Schedule-time validation (D2) is where a buggy caller gets a
loud, typed error. Do **not** invent a universe-tier rejection wire family
for this — if a future op genuinely needs apply-failure broadcast, that's a
separate design.

### D6 — ListenHost + client sidecar surface

- `ListenHost::schedule_server_universe_mutation(op, delay)` forwarder (the
  single-player embedder path to fire config ops through the same pipeline;
  mirrors the existing `schedule_server_mutation` forwarder at
  `factory-host/src/lib.rs:596`).
- Setup-time direct forwarders for parity with the existing
  `add_slot_limit_config` (:930): `set_slot_limit_config`,
  `set_stack_size_config` (thin `NetworkedClient` delegations, which already
  exist at `factory-client/src/lib.rs:1383/:1398`).
- Rustdoc on all three direct config mutators (`Universe` + facades): "boot
  fixture API; mid-session changes in networked mode MUST ride
  `UniverseOp::*` or clients silently desync" — the foot-gun called out in
  §1, now documented at the source.

## 5. Phase breakdown (one Opus session ≈ one commit, green through the full pre-commit gate)

### P1 — mechanism + unit tests

- `factory-protocol/src/mutation.rs`: 3 variants + rustdoc (D1, D4 contract
  note); apply arms in `apply_universe_op` (D2 validation, D3 wake call, D5
  no-op-warns); `PROTOCOL_VERSION` +1 with a history entry (lib.rs:464-707).
- `factory-core`: `SlotLimitConfig::is_raise_of` (`logistics/config.rs`) +
  unit tests (union-walk edge cases: disjoint per_item keys, default-only
  raise, equal configs = raise); `Universe::wake_slot_limit_config_consumers`
  (`orchestrator.rs`, id-ascending sweep) + a direct unit test; unit tests
  for the three `Universe` mutators (closing the existing zero-coverage gap).
- `factory-server`: schedule-time validation in
  `schedule_server_universe_mutation` (D2; extend its error surface — ground
  the current return shape first, §7) + lifecycle unit tests mirroring
  `universe_mutation_schedule_broadcast_apply_full_cycle` (lib.rs:6987) for
  each new op, plus: schedule-reject on shrink, apply-time no-op on a
  raced shrink (schedule raise A, schedule raise B, make B a shrink relative
  to A's result), handle-dedupe unchanged.
- `factory-protocol` roundtrip tests: rkyv roundtrips for **all** `UniverseOp`
  variants + `UniverseMutationScheduled` + `AppliedUniverseMutation` —
  closing the discovered gap (today only the segment tier has them,
  mutation.rs:1310+).
- `factory-host`: the three D6 forwarders + a listen-mode smoke test (config
  op through `schedule_server_universe_mutation` → applied → registry reads
  back).

#### P1 — LANDED (implementation notes)

Grounded + implemented against `6cadf21`. **PROTOCOL 49 → 50** (HEAD was 49;
#222 had not landed, so #143 took 50). SAVE 41 / SPATIAL 40 untouched. Full
pre-commit gate green + `cargo nextest --all-features` (wake_traj/state_traj
byte-identical — no golden carries new-op traffic, as predicted §6).

Decisions confirmed / made during implementation (all conformant with §4;
worth the landing review's eyes):

- **`tracing` added to `factory-protocol`'s deps** (it had none). The shared
  `apply_universe_op` body needs `tracing::warn!` for the D5 apply-time no-op
  taxonomy. Minor, expected — noted in the Cargo.toml.
- **Zero-value defense is load-bearing, not merely belt-and-suspenders.**
  The `SetSlotLimitConfig` apply arm orders the verdict **bounds → zero →
  raise**. The zero check is *not* subsumed by the raise check in one case:
  `AddSlotLimitConfig` validates nothing (D2), so a zero could enter the
  registry; a later `Set` of `0` for that item would pass `is_raise_of`
  (`0 >= 0`) — the explicit zero check catches it. `SetStackSizeConfig`'s only
  gate is the zero check (unrestricted otherwise).
- **`is_raise_of`** lives on `SlotLimitConfig` (natural owner); `has_zero_value`
  added to **both** config types. Union-walk = `self.default < old.default`
  short-circuit + a walk over `self.per_item ∪ old.per_item` keys comparing
  effective `get()` values.
- **D3 routers-excluded scope is sound (not a silent-stall gap).** Verified
  the runtime's own wake model: `wake_storage_neighbors` wakes only **belts**,
  and a belt that gains back-space during its step wakes its upstream
  router/factory (`batch_exec.rs` `wake_on_back_space` →
  `wake_graph_node_disjoint` → `router_arrays.wake`). Belts are the wake
  *conduit*; waking all belts in an affected segment transitively re-engages
  routers. So "factories + belts" mirrors how the sim already propagates a
  storage-space event — no direct router wake needed.
- **`ScheduleError::InvalidSlotLimitConfig { id }`** — one variant covering
  both schedule-time reject reasons (out-of-bounds id ∨ non-raise), documented.
  Schedule-time validation is scoped to `SetSlotLimitConfig` only (D2); `Add`
  and `SetStackSize` schedule unconditionally.
- **Seed fact confirming D4:** `Universe::new()` *and* `new_client()` both seed
  one unlimited config at id 0 (`SlotLimitConfigRegistry::with_unlimited`), so
  `AddSlotLimitConfig`'s `len()`-based mint is identical on both peers with no
  wire mapping — the lockstep test asserts `server_cfg_id == client_cfg_id`.
- **Tests landed**: `is_raise_of` union-walk edge cases + `has_zero_value`
  (config.rs); `wake_slot_limit_config_consumers` (storage-cite, factory-cite,
  no-cite) + the 3 mutators (orchestrator.rs); all-variant rkyv roundtrips +
  `UniverseMutationScheduled`/`AppliedUniverseMutation` (mutation.rs); server
  lockstep-raise / schedule-reject (shrink + OOB) / raced-shrink apply-no-op /
  Add + SetStackSize full-cycle (server lib.rs); listen-mode config-op smoke
  (listen_mode.rs). The full `universe_mutation_schedule_broadcast_apply_full_
  cycle` mirror per-op was folded into the more valuable server+client
  lockstep + full-cycle tests; handle-dedupe rides the generic queue unchanged
  (no op-specific test added — nothing about the new ops touches dedupe).

### P2 — integration + docs

- `client_server_integration.rs`: (a) end-to-end lockstep — config ops
  interleaved with the existing multi-world traffic
  (`build_three_world_universe` :8315 /
  `partial_subscription_keeps_per_world_state_hash_in_lockstep_under_traffic`
  :8469 pattern): assert per-world `state_hash` lockstep at every checksum
  boundary AND the client's registry/config reads back the new values; (b)
  late-joiner: connect a client while a config op is pending → in-flight
  replay (lib.rs:3364) delivers it → applies at the same tick (hash
  lockstep); (c) **the wake regression (non-vacuous)**: a producer stalled
  asleep on a full-by-slot-limit output, raise via the op, assert it resumes
  within a bounded tick count — validated bidirectionally (with the D3 sweep
  neutered the test must fail; note the neuter-check in the test comment).
- Docs: `universe-mutation-audit.md` slot-limit + stack-size rows → ✅ landed
  (+ wire-coverage cells + the raise-only/wake notes);
  `networking.md` `BroadcastUniverseMutationScheduled` row +
  `UniverseMutationScheduled`/universe-tier op-variant lists (2 sites);
  `server-roadmap.md` §6.4 remaining-slices line + §9 issue-map row.
- Close-out (Fable, not the executor): prune this plan, tick #143 off the
  #138 epic, close #143.

#### P2 — LANDED (implementation notes)

Grounded + implemented against `1cd11c3` (P1). **No version bumps** (P2 is
tests + docs only; the PROTOCOL +1 → **50** landed in P1). Full pre-commit gate
green: fmt, clippy (all-features + no-features), `cargo doc`, nextest
sanity-check (**2765**, +3), nextest `--all-features` (**2792**, +3 —
`wake_traj`/`state_traj` **byte-identical**, as predicted §6: the new wakes fire
only on new-op traffic no golden carries), doctests. No divergence from the §4
locked design — all three tests + all doc sites landed as specified.

Decisions / groundings made during implementation:

- **Tests live in the existing `multi_world_state_hash_tests` module**, not a
  new one. That module owns the `dispatch` wire-translation harness (~120 lines,
  already handling `Broadcast{Universe,Applied}UniverseMutation`) and
  `build_three_world_universe` — the exact P2(a) target. A new module would have
  to duplicate or re-export the harness; co-locating is the lower-risk choice
  (matches the "API-wrapper smell" instinct — don't parallel an existing seam).
  Added imports: `StackSizeConfig`, `FactoryStatus`, `FactoryId`, `FactoryRef`.
- **Wake regression (c) non-vacuity verified bidirectionally**: temporarily
  env-gated `Universe::wake_slot_limit_config_consumers` to an early-return
  no-op and re-ran — the test **failed at exactly the load-bearing assertion**
  ("raising the slot limit did not wake the parked producer"); the hook was
  removed after verification (`orchestrator.rs` shows no diff). The neuter-check
  is documented in the test's doc-comment.
- **(c) mechanism grounding**: a source factory's output buffer *and* its
  downstream storage are both bounded by the cited `SlotLimitConfig`
  (`OutputItemBuffer::max_acceptable_item_count(cfg)` / the storage per-slot
  limit). When saturated the source parks at `wake_at_tick == TICK_NEVER`
  reporting `FactoryStatus::OutputsFull` — an *unpowered* factory has full
  satisfaction (`factory_satisfaction` returns `POWER_SCALE` for a
  non-consumer), so it is `OutputsFull`, never `NoPower`. The **load-bearing
  proof is `storage_item_count` growth**, not `factory_status`:
  `factory_status` recomputes live against the *new* registry and would flip to
  `Ready` even with the wake neutered (the factory is still parked at
  `TICK_NEVER` and never runs), so the status check is a non-vacuity *pre-raise*
  gate only. Setup: `SLOTS=2`, `OLD_LIMIT=3` (saturate at 6), `NEW_LIMIT=24`.
- **(a) determinism**: config-op firing is gated to the first `loop_len - 10`
  ticks + a 6-tick drain, so every op applies on both peers before the final
  read-backs; expected values are computed from `num_adds` / `num_stacks`
  counters (not hardcoded), robust to `CHECKSUM_INTERVAL_TICKS`. A boot-time
  `raisable` config (id known pre-server) lets `SetSlotLimitConfig` raise a
  concrete id (a mid-session `Add`'s id is only readable post-apply, D4).
- **(b) in-flight replay path** is the connect handler
  (`handle_client_connected_impl`, `lib.rs:~3395`) shipping
  `BroadcastUniverseMutationScheduled { recipients: [client] }` for every
  pending op; the resync path re-ships (deduped by handle). Non-vacuity: the
  test asserts the connect stream actually carries the op **and** the client
  registry is unchanged pre-apply, so convergence can only come from the replay.

## 6. Versions / parity / gates

- **PROTOCOL +1** (new `UniverseOp` variants = wire break). HEAD is 49 but
  the GO-reviewed #222 plan also claims 49→50 — **whichever lands second
  takes the next number; re-read `PROTOCOL_VERSION` at session start, don't
  assume 50.** SAVE / SPATIAL untouched (config types already in
  `UniverseSnapshot`; no drone/spatial surface).
- Parity goldens: expected **byte-identical** (no existing code path changes
  behavior; new wakes fire only on new-op traffic, which no golden contains).
  Run the wake-trace-gated oracle explicitly: `cargo nextest run
  --all-features` in addition to the sanity-check gate — `wake_traj` must
  stay byte-identical.
- Full pre-commit gate per phase: fmt, clippy (all-features + no-features),
  doc, nextest sanity-check.

## 7. Executor pitfalls

- **Ground before editing** (anchors rot): `grep -n "non_exhaustive" -A3
  crates/factory-protocol/src/mutation.rs`; `grep -rn "match.*UniverseOp\|
  UniverseOp::" --include=*.rs crates/ | grep -v test` (find every match site
  — `#[non_exhaustive]` means non-defining crates may have wildcard arms that
  silently swallow new variants; the shared apply body must be the ONLY
  behavior site); `grep -n "fn schedule_server_universe_mutation" -A20
  crates/factory-server/src/lib.rs` (current return shape for D2's
  schedule-time validation); `grep -rn "wake_research_factories" crates/`
  (the wake-seam family D3 composes from).
- **Wake determinism**: the D3 sweep must iterate in stable index order
  (SoA arrays / sorted ids) — never a `HashMap` — and run inside the shared
  apply body only. No server-only or client-only wake.
- **Don't touch the floor machinery**: `apply_at_tick` scheduling, the
  single-slot `pending_research_bitmap_target` guard, and
  `min_apply_latency` are all untouched by this plan.
- **`is_raise_of` union walk**: `per_item` is a `Vec<(ItemType, u16)>` — do
  not assume sorted; either sort copies or walk via lookups. An item present
  in `old.per_item` but absent in `new.per_item` resolves to `new.default` —
  the comparison is over *effective* `get(item)` values, not vec entries.
- **Zero-value defense** (D2): compare against the constructors'
  `debug_assert!(value > 0)` invariant (`config.rs:38/124`) — release builds
  skip debug_asserts, so the apply-arm check is the real gate.
- The client applies universe ops **before** segment/world pumps
  (lib.rs:2279 ordering comment) — a same-tick segment op citing a
  just-minted config id would work locally but is NOT a supported contract
  (D4 says submit-after-apply because *server-side projected-state
  validation* runs at request time); don't add a test that blesses same-tick
  citation.

## 8. Locked defaults (presented as decided)

- Raise-only `SetSlotLimitConfig` (D2); shrink = future work.
- Blanket per-affected-segment wake, both peers, apply-time (D3); no wake for
  Add / StackSize.
- No `UniverseIdMappings`; read-the-id-after-apply contract (D4).
- Silent deterministic no-op + warn on apply-time violation; no new rejection
  wire family (D5).
- Server-origin only; no client-origin request types (§6.4 default).

## 9. Forward work (file at landing, if warranted)

- Slot-limit **shrink** support: requires designing over-limit tolerance
  (relaxed sanity assertions + clamp-or-spill semantics) — only if a consumer
  appears.
- Per-entity wake precision (replace the blanket segment sweep) — only if the
  blanket sweep shows up in a profile, which at one-shot rarity it should not.
- `UniverseIdMappings` channel on `AppliedUniverseMutation` — when a consumer
  needs schedule-time id knowledge or cross-batch refs (audit default stands).
