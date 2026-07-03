# #212 — Generic `Slot` primitive: de-station / de-drone `factory-core` (design + implementation plan)

**Issue:** [#212](https://github.com/richkcho/factory-lib/issues/212) · **Status:** design settled + Codex-reviewed (GO, 3 rounds — history at bottom); **P0 + P1 + P2 + P3 + P4 landed on local `main` (`3c6d99f` dead-code/trait-fold, `95714b3` slot-level renames, `c4eed93` bank-level `Station*`→`SlotBank*` renames, `b702b15` module move `drone/`→`port/` + type moves + core comment de-droning, `11e968a` `SlotBankSpec` seed split → `factory_spatial::TransportSeed` + PROTOCOL 44→45 / SAVE 39→40 / SPATIAL 39→40 bumps). P0–P3 byte-identical; P4 — expected to be the one byte-changing phase — **also came out byte-identical for canonical state** (nested `TransportSeed` archives to identical rkyv bytes + `state_hash` excludes the version header), so parity `state_traj`+`wake_traj` are unmodified and goldens were NOT re-recorded; the three version bumps were kept as the declared defensive contract for the changed Rust type shape. P5 (docs sweep + distillation + final acceptance) next.** · **Plan lifecycle:** prune on land, distill into `docs/claude/closed-core-boundary.md` / `architecture.md` / `api-guide.md`.

**Executor model:** each phase below is sized for **one Opus session** ending in one (or two, where noted) commit(s) on local `main`, gated by the phase's acceptance checks. The orchestrator reviews each commit against its phase section. Phases are strictly ordered; a phase must not start until the previous phase's commit passed review.

---

## 1. Problem and goal

`factory-core` is structurally closed (the #101–#109 state partition moved every drone-*state* column out), but drone **naming** still pervades it: the per-station item container is `StationSlot*` / `SegmentStationArrays`, the module is literally `factory-core/src/drone/`, the wire family is `AddStation` / `StationSlot{Add,Remove}Items` / `SetStationSlot*`, and core's `StationSpec` wire type carries raw drone payload fields (`network_id: DroneNetworkId`, `local_drones`/`global_drones: DroneModeConfig`). A "station" is a drone-consumer concept; what core actually owns is a **belt-coupled bank of typed single-stack slots with reserve/push/pull semantics** — pure substrate.

**Goal (the definition of done):** after this workstream,

```bash
grep -riE '\bstations?\b|station[A-Z_]|Station[A-Za-z]|\bdrones?\b|drone[A-Z_]|Drone[A-Za-z]' crates/factory-core/src
```

returns hits **only on the grep-gate allowlist** — everywhere else (identifiers, field names, wire-op variant names, doc comments) the vocabulary is gone. **The grep-gate allowlist** (the single definition; every later gate references this):

1. The type path `factory_spatial::TransportSeed` (whose *fields*, in the leaf crate, legitimately use drone vocabulary — see D5).
2. The **version-history changelog blocks** — the doc comments attached to `SAVE_VERSION` (`snapshot.rs`) and re-exported protocol history that describe *past* format versions. Historical entries keep the type names they shipped with; renaming them would falsify format history. No *current-shape* description may hide there.

`factory-types` keeps `DroneNetworkId` (shared leaf, consumer id — core stops referencing it).

**Non-goals** (deliberately deferred — reviewers: do not flag these as gaps):
- The client-addon architecture and the move of the client station subsystem (cache / overlay prediction / projections) into it. #212 is its prerequisite, not its vehicle.
- Flattening the bank grouping out of core (rejected for this workstream on evidence, §D1; filed as [#213](https://github.com/richkcho/factory-lib/issues/213) — sequenced after #212, co-designed with the client-addon/station-replication model).
- Narrowing `StationSlotId`'s `u32` to `u16` (byte-format change; separate hygiene issue if ever).
- Folding the renamed container into the `logistics` module next to `Storage` (kept as future cleanup; #212 moves `drone/` → `port/` only).
- Any behavior change: no op semantics, no wake semantics, no scheduling change anywhere.
- #211's entity-cap error contract (independent plan; see §D9 for the interaction).

## 2. As-built inventory (what exists today, verified 2026-07-03)

Two-level container in `factory-core/src/drone/`:

| Today | Role | Key facts |
|---|---|---|
| `SegmentStationArrays` (station.rs:770) | Tombstoned SoA of stations, keyed `StationId` (u16) | columns `slot_states: Vec<StationSlots>`, `configs: Vec<StationConfig>`, `global_ids: Vec<StationRef>` + `is_alive`/`generations: Vec<StationGeneration>`/`free_list`/`dead_count` via `impl_tombstoned_arrays!` |
| `StationSlots` (station.rs:116) | Per-station SoA of its slots | `item_counts`, `reserved_outgoing`, `reserved_incoming`, `became_non_empty/full`, `slot_input/output_buffer_ids` — indexed by slot idx |
| `StationConfig` / `StationSlotConfig` / `SlotMode` (config.rs) | per-station / per-slot config | `slots: Vec<StationSlotConfig>` + one `slot_limit_config_id` per station; per-slot `{item_type, capacity, mode, min/max_batch_size}` |
| `SegmentPortState` (segment_state.rs:55) | `Segment.port_state`: container + generic `effect_apply_queue` | already port-named |
| effect seam (effect.rs) | `CorePort`/`CoreEffect{PortWithdraw,PortDeposit,PowerBufferDrain}`/`EffectKind`/`PortObservable`/`DepositBounce`/`StructuralEvent::Port*` | already agent-agnostic; carries `station_generation` field names + `StationId`-typed fields |
| Wire (wire_ops.rs / mutation.rs) | `SegmentOp::{AddStation, RemoveStation, SetStationSlotItemType, SetStationSlotMode, SetStationSlotLimitConfigId, StationSlotAddItems, StationSlotRemoveItems}`, `BufferedNodeRef::{Existing,Pending,Scheduled}StationSlot`, `StationIdRef`/`BuilderStationRef`/`PendingStationId`, `StationSpec`, `OpResult::StationSlot*`, `WireRefKind::Station`, `SegmentIdMappings.stations`, `ConstructionSpec::Station` | rkyv-serialized; `StationSpec = {config, coordinates, network_id, local_drones, global_drones}` |
| IDs (factory-types) | `StationId` u16 (:1308), `StationSlotId` u32 (:1499), `StationRef` (:1329), `StationGeneration` (:679), `PortId{station, slot}` (:631), `NodeId::Port(PortId)` | `PortId` already documents a station slot as "a logistics port" |
| Misplaced consumer types in core | `StationInfo` (joined query type with coords/network/drone counts), `DroneError`, `DroneCountChange` | none read by core's tick. `DroneError` has exactly one non-doc core reference: the `MutationError::StationDroneOperationFailed { station, source: DroneError }` variant — which has **zero constructors** workspace-wide (the similarly-named failure *string* in `factory-drone/src/mutation.rs:410` is built independently; the test that greps for it matches that string, not the enum). `MutationError` is **not** rkyv-archived (`Debug, Clone, PartialEq, Eq` only), so deleting the dead variant is byte-free |

Load-bearing verified facts:

1. **Core's tick never iterates a station's slots as a group.** The wave emits each `(StationId, StationSlotId)` as an independent `GraphNode::Port` step (`schedule.rs:830`, `BatchType::StationSlot`); belt transfer (`execute_station_slot`, segment.rs:1879), effect apply (`apply_due_port_effects`, segment.rs:2129), topology rebuild, and wakes are all per-`(station, slot)`. The grouping is load-bearing only as: (a) atomic multi-slot lifecycle + tombstone reuse, (b) the ABA generation grain (one `StationGeneration` stamps all of a station's slots), (c) the shared per-station `slot_limit_config_id`, (d) config/state addressing.
2. **The scheduler-facing group helpers have no core-tick callers.** `has_actionable_demand` / `has_sub_threshold_demand` / `collect_demand_slots_with_min_batch` are called only from `factory-drone`; `station_info_core_fields` only from `factory-drone`/`factory-client`; `demand_slots_needing` / `supply_slots` have **zero callers** (dead).
3. **rkyv is structural.** `to_bytes` emits field bytes in declaration order — no type or field names. `state_hash` = `xxh3_64` over those bytes (orchestrator.rs:332; composition/save.rs:138). **A pure Rust-identifier rename changes no wire byte, no save byte, no hash** — provided field order, variant order, widths, and `#[rkyv(...)]` attributes are untouched.
4. **The composite `SaveBlob` is gated by the single core `SAVE_VERSION`** (no separate spatial save version); construction ghost bills persist `ConstructionSpec::Station(StationSpec)` in the spatial addon's save section, so a `StationSpec` layout change is a save-format change.
5. `StationSlotOps` (station.rs:579) has exactly **one** impl (`SegmentStationArrays`) — a needless trait.
6. Live versions: `PROTOCOL_VERSION = 44`, `SAVE_VERSION = 39`, `SPATIAL_PROTOCOL_VERSION = 39`. `docs/plans/README.md` reserves **45** for #211 (whose implementation has not started).

## 3. Design decisions (locked)

### D1. Rename, don't restructure: core keeps the two-level container

The bank grouping **stays in core** under a generic name. The alternative — flatten to standalone per-segment slot entities and let `factory-drone` own the station→slot-set mapping — is a coherent *end-state* but a separate structural workstream, **filed as #213** (sequenced after #212, co-designed with the client-addon/station-replication model). For this workstream it was rejected on the evidence in §2.1: it buys no behavioral capability (core already treats slots as independent graph nodes) and costs (a) a per-slot ABA generation regrain (every `CoreEffect` stamp, wire ref, and sidecar), (b) cross-tier atomic creation (a station's slots + the drone-side identity would have to appear atomically on both peers — a new #164-class divergence surface), (c) re-keying the spatial index, supplier cache, `FlightInfo` addressing, client caches, and reconfig locks. #212 is the *naming* half of the boundary; the structure is already right.

### D2. The name set: `SlotBank` / `Slot`

The primitive (per the issue) is the **`Slot`**: a single-stack typed container with reserve/push/pull. The grouping is a **`SlotBank`**: a bank of slots sharing one lifecycle, one ABA generation, one `slot_limit_config_id`, and belt coupling. `Port` (the strongest alternative) is **rejected for the container**: `PortId` *already means* the `(station, slot)` endpoint — `NodeId::Port` is documented as "a logistics port (station slot)" — and the effect seam (`PortWithdraw`/`PortDeposit`/`CorePort`/`PortObservable`) names exactly that endpoint. Renaming the container to `Port` would collide head-on with the seam vocabulary settled by #101–#109/#191. `Pad`/`Dock`/`Bay`/`Terminal` are free but are physical-facility metaphors (agent-flavored); `Bank` has zero existing uses in core/types. The full mapping is the per-phase tables in §5; headline renames:

| Today | After | Where |
|---|---|---|
| `StationId` (u16) | `SlotBankId` | factory-types |
| `StationRef` | `SlotBankRef` | factory-types |
| `StationSlotId` (u32) | `SlotId` | factory-types |
| `StationGeneration` | `SlotBankGeneration` | factory-types |
| `PortId { station, slot }` | `PortId { bank, slot }` | factory-types (field rename only) |
| `SegmentStationArrays` | `SlotBankArrays` | core |
| `StationSlots` | `SlotBank` | core |
| `StationConfig` | `SlotBankConfig` | core |
| `StationSlotConfig` | `SlotConfig` | core |
| `SlotConfiguration` | `SlotConfigParams` | core (avoids `SlotConfig` vs `SlotConfiguration` near-collision) |
| `StationSpec` | `SlotBankSpec` | core (fields restructured in P4, §D5) |
| `crate::drone` module | `crate::port` module | core |

Naming rationale notes: `SlotBankArrays` follows the `{Entity}Arrays` convention (`FactoryArrays`, `PowerBufferArrays`) — the `Segment` prefix is dropped. `SlotBank` (the per-bank inner SoA) is the row type of `SlotBankArrays`, exactly as a factory is the row of `FactoryArrays`. `SlotId` coexists with the informal SoA-arena register (`slot_idx` locals for tombstone positions) the same way `StationSlotId` did; the typed id always means "slot within a bank". `SlotMode`, `DemandSlotInfo`, `has_actionable_demand`, and the reserve/available accessor names are already generic and keep their names. Known residual overloads, accepted: `SlotLimitConfig*` (belt/buffer stack-limit config), `SlotFilter` (Storage's per-cell filter), `RouterPortSlot` — all pre-existing, none station-flavored.

**Relation to `Storage` (for the record):** `Storage` is the multi-slot *inventory* container (`slots: Vec<Option<Stack>>`, `SlotFilter`, FIFO/LIFO, no reservations). A `Slot` in a `SlotBank` is the *logistics endpoint* cell: exactly one item type by config, with `reserved_incoming`/`reserved_outgoing` flow-reservations, belt coupling, and wake transition flags. They stay distinct types; no unification is attempted or wanted here.

### D3. The effect seam does not change

`CorePort`, `PortId`, `CoreEffect::{PortWithdraw, PortDeposit, PowerBufferDrain}`, `EffectKind`, `EnqueuedEffect`, `PortObservable`, `StructuralEvent::Port*`, `apply_port_reserve`, `SegmentPortState` — all keep their names (they are already agent-agnostic, and `docs/claude/closed-core-boundary.md` §2 is written around them). Only their **station-typed/-named fields** rename: `station_generation` → `bank_generation`, `PortObservable.station_present` → `bank_present`, `DepositBounce.station` → `bank`, `PowerBufferDrain.owner: SlotBankId`. Field renames are byte-free (rkyv is positional).

### D4. Byte-identity is the master gate for every rename phase — scoped to canonical state

Because rkyv embeds no names (§2.3), phases P0–P3 must land with **zero canonical-state byte drift**. The contract, precisely:

**In the byte-identity contract (must not change in P0–P3):** save bytes; `state_hash`; the parity goldens (`state_traj` *and* `wake_traj`), which pass **without re-recording**; and the archived *layout* of every rkyv type (field order, variant order, widths, `#[rkyv(...)]`/`#[repr(...)]` attributes). No version constant is bumped by a rename.

**Explicitly OUTSIDE the contract — diagnostic strings:** human-readable text that happens to ride the wire as `String` payloads *does* change when it names renamed vocabulary, and that is intended: `MutationError`'s `Display` texts (serialized into `OperationFailureInfo.reason` via `to_string()`), `ConstructionSpec::variant_name()` (serialized into ghost `MalformedSpec(...)` reasons), and `Debug`-formatted renamed types inside consumer-built failure strings. These strings are **never persisted, never hashed, never golden-captured** (`operation_failures` are transient broadcast diagnostics; `state_hash`/saves cover canonical sim state only) and all lockstep peers run the same build (`BuildCompat` gates equal versions — mixed-build interop is not a supported configuration), so every peer produces identical strings. Changed diagnostics therefore need no version bump. Two obligations ride with this: (a) tests that assert on those strings update in the same phase; (b) the phase verifies **no production code string-matches** on renamed diagnostic text (`rg '\.reason\.contains|contains\("Station'` over non-test code → 0) — parsing diagnostics in production would be a pre-existing bug this plan must not paper over.

Corollary discipline for the executor: a rename must never reorder struct fields or enum variants, change a field's width/type, or touch a `#[rkyv(...)]` attribute. If a rename seems to require one of those, stop — it belongs in P4 or it's out of scope. (The parity gate is run by hand every phase — the pre-commit gate does *not* run the parity binary; it is `--features wake-trace`/`--all-features` gated. See the standard gate block in §5.)

### D5. `StationSpec` split: substrate spec + leaf-typed consumer seed (the one byte-changing edit)

Today core's `AddStation` carries `StationSpec { config, coordinates, network_id, local_drones, global_drones }` — four consumer fields core never reads (extracted spatial-side by `SpatialSim::commit_segment_batch_paired`'s `add_seeds` path on both peers, which is what keeps client mirrors deterministic). The drone vocabulary in those field/type names is the last structural leak. Decision:

```rust
// factory-spatial (leaf; gains a `factory-types` dependency for DroneNetworkId)
pub struct TransportSeed {
    pub coordinates: GlobalPosition,
    pub network_id: DroneNetworkId,
    pub local_drones: DroneModeConfig,
    pub global_drones: DroneModeConfig,
}
impl TransportSeed { /* with_drones / with_local_drones / with_global_drones / total_drones move here */ }

// factory-core
pub struct SlotBankSpec {
    pub config: SlotBankConfig,
    pub seed: factory_spatial::TransportSeed, // opaque to core: never read by core code
}
```

- Core references exactly one leaf type path; the drone-named fields live in `factory-spatial`, which already owns `DroneModeConfig` by design (#187) and is the sanctioned home for consumer-domain substrate.
- The new dependency edge `factory-spatial → factory-types` is acyclic (types depends on nothing) and is the cheapest way for the seed to carry `DroneNetworkId`. (Alternative — moving `DroneNetworkId` into factory-spatial — touches every consumer crate for no additional de-droning of *core*; rejected.)
- Rejected alternatives: **opaque `Vec<u8>` seed** (addon-frame style — loses type safety on a lockstep-critical path and adds apply-time decode-failure semantics for no current second consumer); **carrying the seed on the spatial wire** (splits one atomic add across two wire tiers; a #164-class pairing/divergence surface).
- This changes the archived layout of `SegmentOp::AddSlotBank` (flat fields → nested seed struct) ⇒ **`PROTOCOL_VERSION` bump**; because ghost bills persist `ConstructionSpec` (now `::SlotBank(SlotBankSpec)`) inside the composite save ⇒ **`SAVE_VERSION` bump**; and because `ConstructionSpec` also rides the **spatial wire** — `GhostOp::PlaceGhost`/`ConfigureGhost` carry `Box<ConstructionSpec>` (spatial-protocol changelog v27), and `SpatialTick` carries `ConstructionEvent`s/`AppliedGhostMutation` embedding it — ⇒ **`SPATIAL_PROTOCOL_VERSION` bump** as well. All three bump in P4. Goldens: `state_traj` re-recorded, **`wake_traj` byte-identical** (no timing/behavior change).

### D6. Consumer types move out of core (P3)

- `StationInfo` (the *joined* query type: config + slots + coordinates + network + drone counts) moves to `factory-drone` and keeps its name there. Core keeps the substrate half, renamed: `StationInfoCoreFields` → `SlotBankInfo` (built by `Segment::slot_bank_info`, née `station_info_core_fields`); `StationSlotInfo` → `SlotInfo` (P1). `SpatialSim::station_info` and the client `StationCacheEntry` keep working via the join, now against `SlotBankInfo`.
- `DroneError` moves to `factory-drone` verbatim. Its one non-doc core dependency — the dead `MutationError::StationDroneOperationFailed` variant (§2, zero constructors) — is deleted in **P0**, which is what makes this move legal without a `factory-core → factory-drone` edge. P3 re-verifies zero core references before the move.
- `DroneCountChange` moves to `factory-drone` (it is the payload of `SpatialSegmentOp::SetStationDroneCount`; the "generic payload shape" rationale for core residency dissolves once core is de-droned). Byte-free (crate moves don't change rkyv layout).

### D7. Consumer-crate naming policy: domain names stay, mirrors follow core

`factory-drone`, `factory-client`, `factory-server` (and factory-spatial) legitimately speak "station" and "drone" — that is their domain. Policy:

- **Keep** consumer-owned domain identifiers: `SegmentStationSpatialIndex`, `StationWireRef`, `SpatialSegmentOp::SetStationDroneCount`/`SetStationPowerSource`, `StationMeta`, `station_coords`, `FlightInfo`, client `StationCacheEntry` / `station_cache` / `observe_station` / `projected_station` / `DomainKey::Station`, server `station_slot_reconfig_pending`, test file names like `station_slot_aba.rs`. A drone station is, from now on, *defined* as "the drone-side composition over a core slot bank" — one sentence to add to `docs/claude/spatial-boundary.md`.
- **Rename** anything that *mirrors a renamed core name 1:1*: type usages (mechanical, compiler-driven), the client overlay mirror enums `PendingOpInputs::{StationSlotAddItems→SlotAddItems, StationSlotRemoveItems→SlotRemoveItems, SetStationSlotItemType→SetSlotItemType, SetStationSlotMode→SetSlotMode, SetStationSlotLimitConfigId→SetSlotBankLimitConfigId}`, `OpPrediction::{StationSlot*→Slot*}`, `RemovalSpec::Station→SlotBank`, `predict_station_slot_*` → `predict_slot_*`.
- **No type aliases** (`type StationRef = SlotBankRef` is banned): one type, one name, workspace-wide — aliases create a permanent grep hazard.

### D8. Comments and rustdoc in core are part of the rename

Core's doc comments are saturated with drone/station prose and `factory_drone::*` cross-crate pointers (e.g. `drone/mod.rs`, `effect.rs`, `station.rs` headers). P3 rewrites them **consumer-generically**: "drone" → "a consumer/agent/addon", concrete `factory_drone::Foo` pointers → either the generic seam contract or a `docs/claude/*.md` reference. Rewrites are minimal-edit (preserve every technical claim; do not invent facts; where a comment states a cross-crate fact that can't be verified from core, keep its substance and only swap the vocabulary). The final grep gate (§1) enforces completeness; the phase-P3 review pass checks fidelity.

### D9. Versions, goldens, #211 coordination

- P0–P3: **no version bumps**, goldens byte-identical (D4).
- P4: `PROTOCOL_VERSION` +1, `SAVE_VERSION` 39→40, **and `SPATIAL_PROTOCOL_VERSION` 39→40** (the spec rides the spatial wire inside `ConstructionSpec`, D5); `state_traj` re-record with the bumps declared in the commit message; `wake_traj` must remain byte-identical. **(Landed `11e968a`: `state_traj` came out byte-identical — the nested `TransportSeed` archives to identical bytes and `state_hash` excludes the version header — so no re-record happened; the bumps are declared defensively. See the P4 settled block.)**
- **Protocol-slot coordination with #211:** `docs/plans/README.md` reserves 45 for #211, but #211's implementation has not started. Rule: *whichever workstream lands its bump first takes the next live number and updates the other plan's README line*. If #212 P4 lands first, it takes 45 and #211 moves to 46 (its plan body already needs a version-ref reconciliation pass — noted in the README entry, not this plan's job).
- **Merge-conflict surface with #211:** #211's C0/C1 touch `SegmentStationArrays::add` and wire ingress. Recommendation: do not interleave; finish #212 (or at least P2) before starting #211 implementation. Flagged for the user; not enforceable here.

## 4. What #212 explicitly does *not* touch

Behavioral surface (unchanged, and the parity gates prove it): op semantics and apply order; reservation arithmetic; wake/sleep semantics and the transition-flag contract; the two-lane effect seam; scheduling; the reconfig-lockout family; save/restore semantics (P0–P3) — and, throughout, `SlotMode`'s variants and meaning (`Supply{push_enabled}`/`Demand`/`Disabled` are generic logistics vocabulary: any transport agent, incl. construction kits, uses them).

## 5. Phase plan

**Standard gate block** — every phase runs all of these before its commit (and the commit must not land otherwise):

```bash
cargo fmt --all
cargo clippy --all-targets --all-features -- -D warnings
cargo clippy --all-targets --no-default-features -- -D warnings
cargo doc --no-deps --all-features          # intra-doc links WILL break on renames; fix, don't suppress
cargo nextest run --features sanity-check
cargo nextest run --all-features            # includes the parity binary: state_traj + wake_traj goldens
cargo check -p factory-server --no-default-features
cargo nextest run -p factory-core --no-default-features
cargo test --doc
```

plus the phase's own grep gate. For P0–P3 the parity goldens must pass **unmodified** (byte-identity, D4); a golden diff in those phases is a bug in the phase, full stop. Commit messages follow repo convention and end with the phase tag (e.g. `refactor(#212): P1 slot-level renames`).

**Executor guardrails (all phases):**
- Do renames with targeted `sed`/`rg` sweeps **scoped per crate**, then fix the fallout by compiler error, not by blind global sed. Never run a bare `s/station/…/` across `factory-drone`/`factory-client`/`factory-server` — those crates keep their domain names (D7).
- Never reorder fields/variants or touch `#[rkyv]`/`#[repr]`/derive lists while renaming (D4).
- Doc-comment prose in *consumer* crates that talks about stations stays; only renamed *identifiers* inside those comments update.
- If a not-listed station-flavored identifier turns up mid-phase (the tables below are families, not exhaustive line lists — grep gates enforce completeness), rename it consistently with the family and note it in the commit message.

---

### P0 — Dead code + trait fold (prep; tiny; same session as P1, separate commit)

1. Delete `SegmentStationArrays::demand_slots_needing` and `::supply_slots` (zero callers — re-verify with `rg` before deleting).
2. Delete the dead `MutationError::StationDroneOperationFailed` variant (zero constructors workspace-wide, §2; `MutationError` is not rkyv-archived, so the deletion is byte-free — the failure *string* of the same name in `factory-drone/src/mutation.rs` is independent and stays). This unblocks the P3 `DroneError` move (D6).
3. Fold the single-impl `StationSlotOps` trait into inherent methods on `SegmentStationArrays`. Executor note (settled at P0 time): 4 of the trait's 13 methods already exist as behavior-identical inherent methods — for those, just delete the trait defaults and keep the pre-existing inherent methods untouched; add only the trait-exclusive methods as inherent (`Self::StationId` → `StationId`); drop the trait's `station_idx` hook (dead once the trait is gone — inherent code uses `id.idx()` directly). Drop the `use ...StationSlotOps` at the cross-crate call sites (`factory-drone`); delete the trait and its impl block.
4. No other changes.

**Gate:** standard block; parity byte-identical; `rg 'StationSlotOps|demand_slots_needing|supply_slots|StationDroneOperationFailed' crates/factory-core/` → 0.

**Review checklist (orchestrator):** diff is deletion + method-motion only; the trait-exclusive methods are byte-identical moves; the 4 shadowed trait defaults are pure deletions — verify the surviving inherent methods really are behavior-identical to the deleted defaults (the defaults route through `slot_states().get(station_idx(id))`, the inherent ones index directly); no signature drift; no stray behavior edits.

### P1 — Slot-level renames: every identifier containing `StationSlot` (one session with P0)

Workspace-wide, all crates + tests. Families:

| Today | After |
|---|---|
| `StationSlotId` (factory-types) | `SlotId` |
| `StationSlotConfig` | `SlotConfig` |
| `SlotConfiguration` | `SlotConfigParams` |
| `StationSlotInfo` | `SlotInfo` |
| `SegmentOp::StationSlotAddItems` / `StationSlotRemoveItems` | `SlotAddItems` / `SlotRemoveItems` |
| `SegmentOp::SetStationSlotItemType` / `SetStationSlotMode` | `SetSlotItemType` / `SetSlotMode` |
| `SegmentOp::SetStationSlotLimitConfigId` | `SetSlotBankLimitConfigId` (bank-level op: it sets the per-bank field) |
| `OpResult::StationSlotAddItems` / `StationSlotRemoveItems` | `SlotAddItems` / `SlotRemoveItems` |
| `MutationError::StationSlotNotFound` | `SlotNotFound` |
| internal IR `StationSlotOp` / `StationSlotItemOp` | `SlotConfigOp` / `SlotItemOp` |
| `BufferedNodeRef::ExistingStationSlot` / `PendingStationSlot` / `ScheduledStationSlot` | `ExistingPort` / `PendingPort` / `ScheduledPort` (they are belt-edge *endpoint* refs = ports) |
| `BatchType::StationSlot` | `BatchType::Port` (matches `GraphNode::Port`) |
| fns/fields: `station_slot_add_items`, `apply_station_slot_op`, `rebuild_station_slot_filters`, `execute_station_slot`, `wake_station_slot_neighbors`, `derive_station_slot_adjacency`, `station_slot_ops`, `station_slot_item_ops`, `item_loss.station_slots`, … | drop the station word: `slot_add_items`, `apply_slot_config_op`, `rebuild_slot_filters`, `execute_port_slot`, `wake_slot_neighbors`, `derive_port_adjacency`, `slot_config_ops`, `slot_item_ops`, `item_loss.slots` |
| client mirrors (D7): `PendingOpInputs::StationSlot*` / `SetStationSlot*`, `OpPrediction::StationSlot*`, `predict_station_slot_*` | `Slot*` / `SetSlot*` / `predict_slot_*` |

Consumer-crate call sites and tests update mechanically (types/variants only). `factory-drone`-owned identifiers containing `station_slot` as *domain* prose (e.g. `station_slot_reconfig_pending` on `SpatialSim`) **keep** their names.

**P1/P2 boundary note (settled at P1 time):** `StationSlots` — the per-bank container type — plus its `station_slots`/`station_slots_mut` accessors and the `station_slots_*` test fn names are **bank**-level (P2's `→ SlotBank` family) despite lexically containing "StationSlot". Do **not** rename them in P1. Conversely `item_loss.station_slots` *is* P1 (per-slot losses field, in the table above) even though the precise gate below can't see it — rename it per the table.

**Gate:** standard block; parity byte-identical; grep gate: `rg -iP 'stationslot(?!s)|station_slot(?!s)' crates/factory-core crates/factory-types crates/factory-protocol crates/factory-client/src` → 0 (the lookahead exempts the P2-owned container family; drone/server keep domain uses; client keeps none). List the surviving container-family hits (`StationSlots` + accessors + test names) in the commit message, mirroring P2's allowlist pattern.

**Review checklist:** rkyv-bearing enums (`SegmentOp`, `OpResult`, `BufferedNodeRef`) — confirm variant *order* unchanged (diff should show name-only edits on the same lines); parity goldens untouched in the diff; no `#[rkyv]` attribute lines in the diff; client mirror enums renamed but `DomainKey::Station` untouched; diagnostic-string fallout per D4 (`MutationError::SlotNotFound` Display text, string-asserting tests, no-production-string-matching check).

### P2 — Bank-level renames: every remaining core/types `Station` token (one session)

The big one (~900 workspace refs). Families:

**factory-types:** `StationId → SlotBankId`, `StationRef → SlotBankRef`, `StationGeneration → SlotBankGeneration`, `PortId.station → PortId.bank`; update the `define_generation!` doc and `PortId`/`NodeId` rustdoc to slot-bank vocabulary. (`DroneNetworkId` stays.)

**factory-core:**

| Today | After |
|---|---|
| `SegmentStationArrays` | `SlotBankArrays` |
| `StationSlots` | `SlotBank` |
| `StationConfig` | `SlotBankConfig` |
| `StationSpec` | `SlotBankSpec` (fields unchanged until P4) |
| `StationIdRef` / `BuilderStationRef` / `PendingStationId` | `SlotBankIdRef` / `BuilderSlotBankRef` / `PendingSlotBankId` |
| `SegmentOp::AddStation` / `RemoveStation` | `AddSlotBank` / `RemoveSlotBank` |
| `ConstructionSpec::Station` (+ `variant_name` string) | `ConstructionSpec::SlotBank` / `"SlotBank"` |
| `WireRefKind::Station` | `WireRefKind::SlotBank` |
| `MutationError::StationNotFound` | `SlotBankNotFound` |
| `SegmentIdMappings.stations` / `CommitResult.added_stations` | `slot_banks` / `added_slot_banks` |
| `Universe::validate_station_ref` | `validate_slot_bank_ref` |
| `station_aba_ok` | `slot_bank_aba_ok` |
| `SegmentPortState.station_arrays` (+ accessors) | field `slot_banks`, accessors `slot_banks()` / `slot_banks_mut()` |
| `add_station` / `remove_station` / `add_station_to_segment` / `wake_station` / `station_info_core_fields` → | `add_slot_bank` / `remove_slot_bank` / `add_slot_bank_to_segment` / `wake_slot_bank` / `slot_bank_info` |
| `station_slots(id)` / `station_slots_mut(id)` accessors + `station_slots_*` test fn names (deferred from P1 — the container family) | `slot_bank(id)` / `slot_bank_mut(id)` / `slot_bank_*` tests |
| schedule/batch step-list fields `BatchLayer.station_slots` / `SccBlock.station_slots` (lists of per-port execution steps; lexically exempted by P1's lookahead gate) | `ports` (consistent with `BatchType::Port` / `GraphNode::Port`) |
| `StationInfoCoreFields` | `SlotBankInfo` |
| effect-seam fields (D3): `station_generation` → `bank_generation`, `PortObservable.station_present` → `bank_present`, `DepositBounce.station` → `bank`, applied-withdraw log types | field renames only |
| `CacheTracking`: `station_dirty` / `station_removed` / `mark_station_removed` | `slot_bank_dirty` / `slot_bank_removed` / `mark_slot_bank_removed` |
| `station_ref_dep_failed` / `failed_stations` / `station_adds` / `station_pending_ids_in_order` / `station_specs_by_pending_id` / `station_idx` / `station_cfg` / … | mechanical `slot_bank_*` sweeps |
| `WireCascadeReason`, remap tables, resolver arms (`push_station` → `push_slot_bank`, `is_cb_station` → `is_cb_slot_bank`) | mechanical |

**Explicit P2 allowlist (NOT renamed here; later phases own them):** `StationInfo` (moves P3), `DroneError` / `DroneCountChange` (move P3), `StationSpec`'s *fields* `coordinates`/`network_id`/`local_drones`/`global_drones` (P4), the `crate::drone` module path (P3), all core doc-comment prose (P3).

**P2 settled decisions (at P2 time — landed `c4eed93`):** the table is a family list, not exhaustive; three calls the executor made, per the guardrail (rename family-consistently + note):
- **`WakeKind::{Station, StationScheduled}` → `SlotBank`/`SlotBankScheduled`** (`factory-core/src/utils/wake_trace.rs`). A golden-pinned `#[repr(u8)]` entity-tag defined in core's shared wake-recorder but *recorded only* from `factory-drone`'s `SegmentStationSpatialIndex` (core itself records only `Factory`/`Router`/`Belt`) — not in the table/allowlist/D7 keep-list, so it was surfaced and **user-confirmed → `SlotBank`** (entity-named like its siblings; the wake is keyed on the bank id). Discriminants `3`/`4` are preserved, so `wake_traj` stays byte-identical — a name-only change. Its doc comment still names `SegmentStationSpatialIndex` (drone prose → P3.3 sweep).
- **Core-internal test idents** were renamed here, **pulled forward from P3.4** (which is now done — the P2 core-src gate demands them). See the P3.4 note.
- Non-table, family-consistent: `RemovalOp::Station→SlotBank` (core-internal enum), `SegmentOp` variant field `station→bank` (matching `PortId.bank`), and the pending-id lookup `Universe::station(pending)→slot_bank` — an **entity-name method** parallel to `belt(pending)`/`fluid_node(pending)`, so `slot_bank`, **not** the bare `bank` that id-pair *fields* take (`SlotBankArrays::slot_bank(id)` coexists — different receiver, no conflict).

**Consumer crates:** type-usage fallout is compiler-driven. Keep (D7): every drone/client/server-owned `station`-named identifier. `factory-drone`'s `StationWireRef { id: SlotBankId, generation }` keeps its name; `SetStationDroneCount` keeps its name.

**Gate:** standard block; parity byte-identical; grep gate: `rg 'Station' crates/factory-core/src crates/factory-types/src crates/factory-protocol/src` → hits only on the P2 allowlist above (list them in the commit message); `rg 'station' crates/factory-core/src --type rust -g '!*.md'` in *identifier position* → allowlist only (prose swept in P3).

**Review checklist:** `impl_tombstoned_arrays!` invocation updated coherently (`SlotBankArrays, SlotBankId, narrow, u16, generation = SlotBankGeneration`); `id_ref!`/`builder_ref!`/`pending_id!` macro instantiations renamed as triples; `PortId` field rename did not reorder fields (rkyv!); resolver/`SegmentIdMappings` tuple shapes unchanged; parity goldens untouched; allowlist in commit message matches the plan's; diagnostic-string fallout handled per D4 — `Display`/`variant_name` texts updated with the vocabulary, string-asserting tests updated in-phase (e.g. `MalformedSpec(Station)` → `MalformedSpec(SlotBank)`), and the no-production-string-matching check ran clean.

### P3 — Module restructure, type moves, comment de-droning (one session)

1. **Module move (byte-free):** `crates/factory-core/src/drone/` → `crates/factory-core/src/port/` with files `mod.rs`, `effect.rs`, `state.rs` (was segment_state.rs), `slot_bank.rs` (was station.rs), `config.rs`. All `crate::drone::` paths → `crate::port::`. Re-export surface preserved (`pub use` list equivalent minus moved types).
2. **Type moves:** `StationInfo` → `factory-drone` (joined query type; joins `SlotBankInfo` + spatial index; client re-export switches to `factory_drone::StationInfo`). `DroneError` → `factory-drone` (its dead `MutationError` embedding was deleted in P0 — re-verify `rg DroneError crates/factory-core/src` hits nothing but the moving `DroneCountChange` doc comments before the move; note P0 also **demoted the two `DroneError::…` intra-doc links** on those `DroneCountChange` comments to plain code spans to clear the now-unused core import — restore them to intra-doc links here, once both types are co-located in `factory-drone`). `DroneCountChange` → `factory-drone` (next to `SpatialSegmentOp`; its doc comments referencing `DroneError` variants move with it).
3. **Comment sweep (D8):** rewrite every core doc comment / module doc that says drone/station/bot/`factory_drone::` into consumer-generic seam vocabulary or `docs/claude/*.md` pointers. Includes the big module headers (`port/mod.rs` — the three-phase diagram moves its drone-specific prose to a "see spatial-boundary.md" pointer), `effect.rs`, `slot_bank.rs`, `segment.rs` wake sites, `wire_ops.rs`, `mutation.rs`, `utils/wake_trace.rs` (the `WakeKind::SlotBank`/`SlotBankScheduled` variant docs still name `factory_drone::SegmentStationSpatialIndex` + "station wake" — P2 renamed the idents, left the prose), `snapshot.rs` changelog comments (historical changelog entries may keep old names *as history* — they describe past versions; only reword where they describe *current* shape). **Two non-comment prose sites P2 left for the gate** (the P3 `rg` catches both): the `WakeKind` variant docs above, and the drone-vocab `debug_assert!` message in `mutation.rs` (`bare SegmentMutation::commit … the spatial-side station_index can mirror coordinates/network_id/reservoir`) — reword to the generic paired-commit contract.
4. ~~Rename core-internal test module names/idents (`station_sidecar_tests` etc.).~~ **Done in P2** — the P2 core-src grep gate (identifier-position `station` → allowlist only) forced these forward: `station_sidecar_tests`→`slot_bank_sidecar_tests`, `station_slots_*`→`slot_bank_*`, `alloc_station`→`alloc_slot_bank`, `segment_station_add_*`→`slot_bank_add_*`, `size_of_station_id_*`→`size_of_slot_bank_id_*`. Nothing left for P3.

**P3 settled decisions (at P3 time — landed `b702b15`):** byte-identical (parity `state_traj`+`wake_traj` 25/25 **unmodified**; no version bump). The only rkyv-attr diff is `DroneCountChange`'s `RkyvDeserialize`/`RkyvSerialize`→`Deserialize`/`Serialize` — an **import-alias** difference between core and `factory-drone` (`factory-drone`'s `mutation.rs` does `use rkyv::{Archive, Deserialize, Serialize}`; core aliases them), same derive macro, identical archived layout.
- **Type-move homes:** `StationInfo` → `factory_drone::sim` (co-located with its `SpatialSim::station_info` builder); `DroneError` + `DroneCountChange` → `factory_drone::mutation` (next to `SpatialSegmentOp`; the two `DroneError::…` doc-links restored). All three re-exported at the `factory_drone` **crate root** (`factory_drone::{StationInfo, DroneError, DroneCountChange}`) so consumers get a clean path; `SlotInfo`/`SlotBankInfo` stay in `core::port`, client lib re-export split (`factory_core::port::SlotInfo` + `factory_drone::{DroneError, StationInfo}`).
- **Comment-sweep method:** 5 parallel comments-only subagents (each self-verifying against the grep gate, no `cargo` — comment edits are compile-inert) covering the mechanical files, + the executor personally on the 3 judgment/allowlist-island files: `port/mod.rs` (header rewrite + the flagship diagram→pointer), `mutation.rs` (the `SlotBankSpec` P4 island + the paired-commit `debug_assert`), `snapshot.rs` (the changelog-vs-current-shape split). Orchestrator-style fidelity review of the diff (sampled ≥10 rewritten blocks vs `closed-core-boundary.md`) before commit.
- **Surviving allowlist hits (listed in the commit):** `snapshot.rs` (the `SAVE_VERSION` "Version history:" block, ~lines 284-760 — historical entries verbatim) + `mutation.rs` (the `SlotBankSpec` P4-deferred surface — `DroneNetworkId`/`DroneModeConfig` field types, the `local_drones`/`global_drones` fields, `drone_count`, the `with_drones`/`total_drones` builders, and the add-seeds tuple). P4 removes the `mutation.rs` island; only the changelog then remains.
- **P3 gate mechanics (bit the executor; carry into P4/P5):** (a) the gate is **case-insensitive** (`rg -riE`), so `drone[_A-Z]` matches `drone`+ANY letter → `local_drones`/`with_drones`/`total_drones` **do** trip. (b) `\bdrone\b` matches the hyphenated crate name `factory-drone` (hyphen = word boundary) and any `drone-*.md`/`station-*` doc filename, but **not** `factory_drone` (underscore); so core comments drop the hyphenated crate name and cite only no-token docs (`spatial-boundary.md`/`closed-core-boundary.md`/`architecture.md`), while gate-safe pointers like `factory_drone::SpatialSim` / `factory_drone::SpatialSnapshot` are kept for precision. (c) intra-doc links in a **module `//!` doc** don't resolve relative/bare (`[`config`]`/`[`SlotBankArrays`]` → "no item in scope") — use absolute `crate::port::…` **defining** paths (`cargo doc`, not clippy, is the gate that catches this). (d) moving a type into a crate that already `use`s the label type makes `[`X`](path::X)` a **redundant-explicit-link-target** error → drop the explicit target.
- **Pre-existing doc-staleness surfaced (LEFT for P5 — P3 is vocab-only, not fact-correction beyond stale renamed-type refs):** `power_api.rs`'s "active buffer charging demand" clause (stale since #191 deleted the world-tier `ActivePowerBufferArrays`; carries no gate token); `state.rs`'s module-doc "reservoir" claim on the bank storage (pre-existing since HEAD — the drone reservoir moved consumer-side per the closed-core boundary; the vocab swap kept the pre-existing substance).

**Gate:** standard block; parity byte-identical; grep gate: `rg -riE '\bstations?\b|Station[A-Za-z]|station[_A-Z]|\bdrones?\b|Drone[A-Za-z]|drone[_A-Z]' crates/factory-core/src` → hits only in (a) `SlotBankSpec`'s four consumer fields + their rustdoc (P4 removes them), (b) the §1 grep-gate allowlist (the `SAVE_VERSION`/protocol changelog blocks — historical entries keep their shipped names). List every surviving hit in the commit message.

**Review checklist:** file moves are `git mv` (diff shows renames, not delete+add); re-export surface diff reviewed name-by-name; comment rewrites spot-checked against `docs/claude/closed-core-boundary.md` for fidelity (no invented claims, no lost constraints — sample ≥10 rewritten comments); `StationInfo` join logic moved verbatim; parity goldens untouched.

### P4 — `SlotBankSpec` split + version bumps (one session; the only byte-changing phase)

**P4 prep (verified post-P3, 2026-07-03):**
- **Starting state.** `SlotBankSpec` lives in `crates/factory-core/src/world/mutation.rs` (`~line 2077`) as `{ config: SlotBankConfig, coordinates: GlobalPosition, network_id: DroneNetworkId, local_drones: DroneModeConfig, global_drones: DroneModeConfig }` with its prose already de-droned (P3); the four builders (`with_drones`/`with_local_drones`/`with_global_drones`/`total_drones`) sit on `impl SlotBankSpec` just below. These fields + builders (plus the `add-seeds` accessor tuple that reads them) are the **only** station/drone tokens left in `crates/factory-core/src` outside the `snapshot.rs` changelog — so this phase deleting/relocating them is exactly what drives the final grep gate to fully clean (modulo the changelog allowlist).
- **Where the drone-typed imports live in core NOW.** After P3 moved `StationInfo` out, `DroneModeConfig` / `GlobalPosition` (`use factory_spatial::{DroneModeConfig, GlobalPosition}`) and `DroneNetworkId` (`use factory_types::{…, DroneNetworkId, …}`) are referenced in core **only** from `mutation.rs`'s `SlotBankSpec` block. So step 2's "drop core's now-dead imports" is a clean single-file cleanup; after deleting the fields, `rg 'DroneModeConfig|DroneNetworkId' crates/factory-core/src` must return 0 (re-check `GlobalPosition` separately — it may still be used elsewhere in core).
- **Version-slot resolved.** #211 implementation has **not** started (only its docs commit `9191e58`); #212 P4 lands its `PROTOCOL_VERSION` bump first → **P4 takes `PROTOCOL_VERSION` 44→45**, and #211 rebases to 46 (P5 updates the `docs/plans/README.md` #211 line). Live now: `PROTOCOL 44` / `SAVE 39` / `SPATIAL 39`.
- **Carried P3 gate lessons (apply when writing `TransportSeed`'s doc + rewriting `SlotBankSpec`'s doc + running the final gate):** the grep gate is **case-insensitive** (`drone`+any-letter trips — the deleted `local_drones`/`with_drones`/`DroneModeConfig` were counted survivors); intra-doc links in a module `//!` doc need **absolute** `crate::…` / `factory_core::…` / `factory_spatial::…` paths (relative/bare fail — `cargo doc` catches it); and a `[`X`](path::X)` link whose label type is already `use`d is a **redundant-explicit-link-target** error (drop the explicit target). `factory-spatial → factory-types` is the **only** new dependency edge (acceptance §4) — confirm with `cargo tree -p factory-core` / `-p factory-spatial` after.

1. `factory-spatial`: add `factory-types` workspace dep; define `TransportSeed` (D5) with the builder helpers (`with_drones`, `with_local_drones`, `with_global_drones`, `total_drones`) moved from the old spec.
2. `factory-core`: `SlotBankSpec { config: SlotBankConfig, seed: factory_spatial::TransportSeed }`; delete the four flat fields; core apply path keeps reading only `spec.config`; drop core's now-dead `DroneNetworkId` / `DroneModeConfig` / (if unused elsewhere) `GlobalPosition` imports.
3. `factory-drone`: `commit_segment_batch_paired` add-seeds extraction reads `spec.seed.*`; ghost/construction bill paths compile through `ConstructionSpec::SlotBank(SlotBankSpec)` unchanged semantically.
4. Embedder/test fallout: spec construction sites become `SlotBankSpec { config, seed: TransportSeed { … } }`.
5. **Versions:** `PROTOCOL_VERSION` **44→45** (resolved in the prep block above — #211 has not started, so #212 P4 takes 45; P5 rebases the README #211 line to 46, D9); `SAVE_VERSION` 39→40; `SPATIAL_PROTOCOL_VERSION` 39→40 (the spec rides the spatial wire inside `ConstructionSpec` — `GhostOp`, `ConstructionEvent`, `AppliedGhostMutation` on `SpatialTick`; D5). Changelog doc comments on all three constants per house style (append a **new** current-shape entry — do **not** reword the historical entries; the `snapshot.rs` `SAVE_VERSION` changelog is the grep-gate allowlist).
6. **Goldens:** re-record `state_traj`; `wake_traj` must be byte-identical (re-record is *not* acceptable for wake — a wake diff means a behavior regression).
7. Final core grep gate now applies in full: zero station/drone tokens in `crates/factory-core/src` outside the §1 grep-gate allowlist.

**P4 settled decisions (at P4 time — landed `11e968a`):** the workstream's only version-bumping phase, but — unexpectedly — **byte-identical for canonical state** (parity `state_traj`+`wake_traj` 25/25 **unmodified**; goldens NOT re-recorded — a `PARITY_RECORD=1` would produce a zero diff). Two reasons the expected `state_traj` re-record proved unnecessary: (a) the nested `TransportSeed` archives to **identical** rkyv bytes as the old flat fields (same fields/order/alignment — `GlobalPosition` align-4 + `DroneNetworkId` u32 + 2× `DroneModeConfig` u16 = 28 B contiguous, no padding shift), and (b) `state_hash` (`factory-composition/src/save.rs:138`) hashes `core.snapshot()` + addon state **only** — `SAVE_VERSION` is prepended in `to_save_bytes`, not the hash — and committed banks store SoA (`SlotBankArrays`), so `SlotBankSpec` bytes persist only in ghost bills (`ConstructionSpec::SlotBank` via `GhostSpec.target`, boxed on `GhostOp`), which the identical-archive fact covers. The three version bumps were **kept anyway** = the declared defensive contract for the changed Rust type shape (BuildCompat rejects mixed pre/post-P4 builds; a future `TransportSeed` field-add would diverge the bytes).
- **`TransportSeed` derives** mirror its `factory-spatial` sibling `DroneModeConfig`: `Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, Archive, RkyvDeserialize, RkyvSerialize`. `Copy` preserves the old tuple's copy-out at `add_seeds[&pending]`.
- **Accessor is a pure pass-through:** `slot_bank_specs_by_pending_id` returns `TransportSeed`, body `Some((*id, spec.seed))` — grep `\.seed\.`/`spec.seed` in core = the field def + that one line, **zero** field reads (the D5 review point holds).
- **122 construction sites** wrapped via an anchored perl (4 consecutive `field: expr,` lines; the line-end comma anchor tolerates internal commas like `at_origin(0, 0)`). It **skips** comment-interrupted (2 in `client_server_integration.rs`) + trailing-`//`-comment (3 in `inter_segment.rs`) sites → hand-wrapped those 5; correctly **skips** the non-target `DroneFleetConfig` test-helper struct + `SegmentStationSpatialIndex::add` (`coords:` not `coordinates:`). Compiler `E0560 "no field named coordinates"` pinpoints any miss. Generated code fully-qualifies `factory_spatial::TransportSeed` (uniform, zero import edits) **except** factory-host's 1 site (`factory_client::factory_spatial::` re-export — no direct dep).
- **Plan-prep miss (surfaced at P4):** the P4-prep claimed the spec fields + builders + accessor were the *only* core tokens; it **overlooked core's 4 in-`src` `#[cfg(test)]` spec constructions** (they named `DroneModeConfig`/`DroneNetworkId`/`local_drones`/`global_drones`). Fixed by replacing each whole seed with **`factory_spatial::TransportSeed::default()`** (token-free; core's bare `commit_default_no_assert` never reads the seed, so the values are inert) + pruning the now-dead local `use`s. This is what drove the §1 core gate fully clean.
- **2 stale consumer comments** naming the P2-renamed `StationSpec.local_drones` (factory-drone `mutation.rs` module doc; factory-server `spatial_mutation_wire.rs`) updated to `SlotBankSpec.seed`.
- **Surviving §1 gate hits (core):** ONLY `snapshot.rs` lines 284–767 (the `SAVE_VERSION` "Version history:" block incl. the new v40 entry) — `factory_spatial::TransportSeed` doesn't match the gate ("Transport" carries no token). Changelog entries: the SAVE one (allowlisted block) kept token-light; PROTOCOL/SPATIAL name the fields freely (not core-gated). **#211 slot resolved:** P4 took `PROTOCOL_VERSION` 45 → #211 rebases to 46 (the `docs/plans/README.md` line is P5 step 4).

**Review checklist:** wire layout change confined to the spec (diff `SegmentOp` shows only `AddSlotBank`); all **three** version bumps present with changelog comments; `state_traj` re-record declared in the commit message and `wake_traj` untouched; no seed *read* anywhere in factory-core (grep `spec.seed` / `\.seed\.` in core = only the field definition and pass-through); `TransportSeed` extraction on both commit paths (server + client mirror) — this is the lockstep-critical review point.

### P5 — Docs sweep + distillation + final acceptance (one session)

1. **docs/claude sweep** (staleness-fix discipline: verify each claim against code, per the doc-audit rules): `closed-core-boundary.md` (litmus rows, §2 seam vocab examples, §3 config split — now `SlotBankConfig`; add one line: "the container vocabulary is `SlotBank`/`Slot`; *station* is consumer vocabulary"), `architecture.md` (SoA lists, wake contract, `NodeId` row — fix the stale `NodeId::StationSlot` claim to `NodeId::Port`), `spatial-boundary.md` (ownership diagram + the "a station = drone-side composition over a core slot bank" sentence, D7), `storage-strategies.md`, `id-generation.md` (sidecar table row), `wire-aba-validation.md`, `networking.md` (`ScheduledStationSlot` → `ScheduledPort`), `overlay.md` (op table), `reconfiguration-lockout.md` (op names), `compiled-mode.md` (`GraphNode` naming), `api-guide.md`, `drone-subsystem.md` / `drone-cargo-resilience.md` / `construction-subsystem.md` (only where they name renamed *core* types — their station prose stays), `review-checklists.md` (fix the pre-existing stale `PortEnergyReserve`/`PortEnergyWithdraw` line while there).
2. **CLAUDE.md**: crate table + workstream header lines that name renamed types.
3. Re-verify the §1 grep gate + run the full stress profile once (`cargo nextest run --profile stress --features sanity-check`).
4. Update `docs/plans/README.md` (#212 entry → landed; #211 version-slot line if P4 took 45).
5. Close-out is the orchestrator's (not Opus's): distill §D1–D7 outcomes into `closed-core-boundary.md`'s vocabulary section, prune this plan, update the GH issue.

**Review checklist:** every doc edit verified against code (spot-check ≥5 claims per touched doc); no doc claims about behavior changes (there were none); grep gate output empty; stress run green.

## 6. Risk register

| Risk | Mitigation |
|---|---|
| A "rename" silently reorders rkyv fields/variants (byte drift) | D4 discipline + per-phase parity byte-identity gate + reviewer checks variant order in the diff |
| Renamed diagnostic strings break a hidden string-parsing consumer | D4's no-production-string-matching check (P1/P2); string-asserting tests updated in-phase |
| Blind sed bleeding into consumer-crate domain names | Per-crate scoped sweeps (guardrails); D7 keep-lists; review diff of factory-drone/client for unexpected identifier churn |
| Parity binary not run (pre-commit skips it) | Standard gate block runs `--all-features` nextest explicitly every phase |
| `client-cache-tracking` cfg'd paths bit-rot (renamed `CacheTracking` mutators) | `--no-default-features` check+test in the standard gate block (both feature polarities compile the renamed names) |
| Intra-doc link breakage (workspace denies broken links) | `cargo doc` in the gate block; fix links at rename time. **(P3: realized — module `//!` docs don't resolve relative/bare links; use absolute `crate::…` defining paths. Also hit a redundant-explicit-link-target on a moved type. Both fixed at doc time.)** |
| Comment-sweep hallucination (P3 rewrites inventing facts) | Minimal-edit rule (D8) + orchestrator fidelity spot-check against closed-core-boundary.md. **(P3: closed — 5 comments-only subagents + executor on the 3 judgment files; ≥10 blocks sampled for fidelity; no invented facts, only pre-existing staleness surfaced-and-deferred to P5.)** |
| P4 seed extraction diverges server vs client mirror | Explicit review point (P4 checklist); existing paired-commit tests + `wake_traj` byte-identity |
| #211 lands mid-stream (conflicts on `add`/ingress/version slot) | D9: sequencing recommendation + land-time version-slot rule |
| Test helpers constructing specs break en masse in P4 | Expected mechanical fallout; `tests/common/mod.rs` helpers centralize most spec construction |

## 7. Acceptance (workstream-level)

1. §1 grep gate: zero station/drone tokens in `crates/factory-core/src` (identifiers *and* prose) outside the §1 grep-gate allowlist.
2. All standard gates green at every phase; parity `wake_traj` byte-identical across the entire workstream; `state_traj` **also byte-identical across the entire workstream** — P4's expected re-record proved unnecessary (nested `TransportSeed` archives identically + `state_hash` excludes the version header), so goldens were **never** re-recorded (see the P4 settled block).
3. `PROTOCOL_VERSION`, `SAVE_VERSION`, and `SPATIAL_PROTOCOL_VERSION` each bumped exactly once (all in P4).
4. `cargo tree -p factory-core` still shows no `factory-drone`/`factory-composition` edge (closed-core proof test stays green), and `factory-spatial`'s only new edge is `factory-types`.
5. Docs updated per P5; this plan pruned; #212 closed with the phase-commit list.

---

*Review history: Codex constrained design review (per `docs/claude/design-review.md`), 3 rounds, 2026-07-03. R1: 3 BLOCKING — (1) `DroneError` move blocked by the `MutationError::StationDroneOperationFailed` embedding → resolved: variant verified dead (zero constructors, `MutationError` not rkyv-archived), deleted in P0; (2) `SPATIAL_PROTOCOL_VERSION` wrongly claimed untouched — `ConstructionSpec` rides the spatial wire via `GhostOp`/`ConstructionEvent`/`AppliedGhostMutation` → P4 now bumps all three versions; (3) §1 zero-hits goal contradicted the historical-changelog allowance → single named grep-gate allowlist. R2: prior 3 CLOSED; 1 new BLOCKING — serialized diagnostic strings (`OperationFailureInfo.reason` Display texts, `variant_name()`) change under renames, breaking the "same wire bytes" claim → D4 re-scoped byte-identity to canonical state (saves / `state_hash` / goldens / archived layout), diagnostics explicitly excluded with a no-production-string-matching obligation. R3: CLOSED with code-verified evidence (failure reasons never persisted/hashed/golden-captured; same-build peers produce identical strings); no new findings. **Final verdict: GO.***
