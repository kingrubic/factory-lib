# Spatial substrate + drone-consumer split (#187)

**Status: design, pre-codex.** In-flight plan (rots — re-verify any `file:line`
before acting; prune on completion, distilling the enduring boundary into
`docs/claude/spatial-boundary.md`). Part of the #150 addon umbrella; the deferred
§20.3 step of `addon-decouple-182.md`, reframed by the 2026-06-21 design session.

## 1. Problem (reframed — validated against source, not the issue's framing)

`factory-spatial` conflates a thin **spatial-topology substrate** (per-station
positions + the distance metric) with the **drone subsystem** (scheduler,
`DroneNetwork`, `FlightArrays`, the `SpatialSim` driver, the spatial wire). #187
proposed extracting a substrate. Scoping (`.tmp/spatial-substrate-surface-map.md`,
source-verified) found two things:

1. **The crate split alone is low-value ceremony** — the base-tier substrate is one
   denormalized column (`coordinates`), and the metric already lives in the
   `factory-spatial-types` leaf. The split is a byte-identical move/rename with no
   behavioral payload.
2. **The real, self-contained win is a latent multiplayer-desync bug.** The drone
   distance metric is `f32`: `WorldCoords::distance_to` =
   `(dx²+dy²+dz²).sqrt() as f32` over exact `i32` coords →
   `(distance * rate).ceil()` / `(distance / per_tick).ceil()` →
   integer `TripCost.{energy_cost, travel_ticks}` → `FlightInfo` / `FlightArrays`
   → `state_hash` (xxh3/rkyv) **and** the spatial wire. Both server and client
   mirror compute it every demand-gen; `f32 sqrt`/`ceil` are not bit-identical
   across x86/ARM/WASM, so a platform mismatch desyncs lockstep. This is exactly
   the bug class `FluidNetwork` already fixed with fixed-point (`FLUID_SCALE`,
   `architecture.md:105`); the drone metric is the last determinism-critical `f32`.

So we **reorder**: fix the deterministic metric first (it *is* the substrate's
base-tier core, currently broken), then do the crate split. Both land **before**
combat integrates, per the owner's directive to front-load factory-lib's breaking
changes so combat targets a stable shape (no repeated migration).

## 2. The vision this serves (context, not this doc's scope)

`factory-spatial` becomes a first-class, reusable (GPL) **spatial-topology
substrate** that position-aware consumers build on. Drones reclassify to a
**consumer**; combat (which *will* take the factory-lib dep — its current
"zero-dep" stance is being reversed) is a second, richer consumer co-designed
when its API firms up. The substrate's richer surface (occupancy / pathfinding /
elevation, spatial-query slices) is **deferred** to that co-design — its
requirements don't exist yet, and designing it against beta combat would bake in
wrong assumptions (the §20.4 narrow-seam discipline; the Step-6 "no speculative
2nd subsystem" lesson). This doc delivers only the **foundation**: the
deterministic metric, the coordinate model, and the substrate ⊥ drone crate cut.

## 3. Decisions

### 3.1 Coordinate + metric model
| Frame | Dim | Metric | Rationale |
|---|---|---|---|
| `WorldCoords` (inter-world / "space") | **3D** | 3D fixed-point `isqrt(dx²+dy²+dz²)` → global drone cost | worlds-as-points in 3D space (DSP solar-system clusters); low-cardinality, cheap; interplanetary drones are real (the `global_cost` path) |
| `LocalCoords` (within-world / "surface") | **2D** (drop `z`) | 2D fixed-point `isqrt(dx²+dy²)` → local drone cost | local drones fly fixed-altitude over the surface; occupancy meshes are 2D too — making the metric honestly 2D removes an "ignore-z" footgun |
| Elevation / 3D topology | — | — | **DEFERRED** as a separate additive "base layer" (heightmap sampled by `(x,y)`), *not* a `z` per entity. Keeps the world-building door open at ~zero cost; additive, no migration |

- **Representation:** fixed-point **Q-format** (Fx-style), replacing all `f32`
  distance. The `local_distance_to` (2D) / `world_distance_to` (3D) split is
  preserved — it is exactly today's `local_cost` / `global_cost`.
- The local/global drone-mode split (local-only vs interplanetary drones, distinct
  time/energy cost functions) is **unchanged** — this doc only changes the metric's
  numeric representation and `LocalCoords` dimensionality.

### 3.2 Crate cut (substrate ⊥ drone) — end-state
```
TODAY
  factory-spatial-types      coords + metric  +  DRONE wire enums (FlightInfo, CancelOp, …)   ← MIXED leaf
  factory-spatial            drone driver / scheduler / networks                              ← misnamed
  factory-spatial-protocol   drone wire

END-STATE
  factory-spatial-types*     coords + fixed-point + metric + DroneModeConfig   ← substrate leaf; combat deps this
  factory-drone              FlightInfo/CancelOp/… (drone wire payload types) + driver/scheduler/networks   (today's factory-spatial)
  factory-drone-protocol     wire envelopes (SpatialTick / DroneSegmentOutputs); deps factory-drone   (today's factory-spatial-protocol)
```
**Wire-type home — DECIDED: no separate `factory-drone-types` leaf; the drone wire
payload types (`FlightInfo`, `CancelOp`, …) live in `factory-drone` itself.** Rationale:
(a) the leaf held them only so the *closed core* could name them without a spatial dep —
that need is gone (Phase 1 verified core has zero code dep; the ~3 doc-links are de-linked
in 2a); (b) `factory-drone-protocol` already deps `factory-drone` (one-way), so it reaches
them there; (c) they *can't* live in the protocol crate — the driver uses them internally
(`NetworkOutputs`) and must not dep protocol (cycle-break); (d) nothing needs them without
the driver, so a `-types` leaf would be a crate with no consumer the driver doesn't already
serve (contrast `factory-addon-types`, which has without-driver consumers). **Exception:**
`DroneModeConfig` STAYS in `factory-spatial-types` — `factory-core` + `factory-protocol`
code-depend it (it rides `StationSpec` on the core wire), so it must stay core-reachable.

\* **Naming — OPEN (owner to confirm).** Either keep `factory-spatial-types` as the
substrate leaf (convention-consistent with `factory-types`; the freed
`factory-spatial` name stays unused for now), **or** promote it to `factory-spatial`
(more legible "substrate" name; costs a second rename and breaks the `-types` leaf
convention). Lean: keep `factory-spatial-types` for now — the eventual richer
substrate (occupancy/query logic, when combat lands) can take the `factory-spatial`
name then, with the leaf beneath it.

### 3.3 Module classification (the cut, concrete)
- **Substrate (stays leaf-side):** `WorldCoords`/`LocalCoords`/`GlobalPosition`, the
  distance metric, the new fixed-point type. `transport.rs`'s
  `TransportDistance::between` is a thin drone-flavored shim over the leaf metric —
  stays drone-side, calls the substrate metric.
- **Drone-consumer (becomes `factory-drone`):** `transport_cost`, `cache`,
  `network`, `flight`, `queues`, `drone_coord`, `mutation`, `policy`, `sim`,
  `spatial_snapshot`, `SegmentSpatialState`, and the 9 drone columns of
  `SegmentStationSpatialIndex` (the 1 base-tier `coordinates` column is mirrored
  from the substrate type; the 4× coordinate denormalization — segment index,
  `DroneNetwork.station_coords`, `FlightInfo.{src,dst}_pos`, `StationSpec.coords` —
  is **left as-is**; de-duping into a canonical positions table is deferred).

## 4. Plan (phased; each sub-slice = own commit, full gate + parity, own codex diff-review)

### Phase 1 — deterministic fixed-point metric (behavioral)
- **1a (additive, goldens HOLD):** introduce the fixed-point Q-format type in
  `factory-spatial-types` with rkyv `Archive`/`Serialize`/`Deserialize` + the op-set
  the call sites need: `isqrt`, `dist_squared`, `mul`/`div`, ceil-to-int,
  `Add`/`Sub`/`Neg`, `Ord`/`Eq`/`Hash`. **Overflow-safety (codex r1 BLOCKING):** ALL
  intermediates accumulate in `i128`/`u128`, NOT `i64` — both `dist_squared`
  (3 × `i32`² ≈ 2⁶⁵·⁶, exceeds `u64`) AND the cost multiply `distance × rate`
  (`distance` ≈ 2³³ via `isqrt` of full-range coords, × an unvalidated `u32`
  `CompactEnergy` rate ≈ 2³² ⇒ ≈ 2⁶⁵ > `i64::MAX`; rates are unvalidated, `sim.rs:2708`).
  Outputs then saturating-cast to `CompactEnergy` (u32) / clamp to `MAX_FLIGHT_LEG_TICKS`
  — preserving today's `saturating_add`/`.min()` output discipline. No call site switched yet.
- **1b (behavioral, goldens RE-RECORD):** switch the metric (`distance_to` /
  `local_distance_to` / `world_distance_to`) from `f32` → fixed-point; drop
  `LocalCoords.z` (2D); rewrite `transport_cost.rs` cost math
  (`local_cost`/`global_cost` ceil casts) to fixed-point; turn `SupplierCache` sort
  comparators from `partial_cmp().unwrap_or(Equal)` into total `Ord`. Version bumps:
  `SAVE` + `SPATIAL_PROTOCOL` + `PROTOCOL` — the `PROTOCOL` bump is **definite, not
  conditional** (codex r1): dropping `LocalCoords.z` reshapes `GlobalPosition`, and
  `StationSpec.coordinates: GlobalPosition` rides the core wire (`mutation.rs:2077`).
  All 8 parity `state_traj` re-record
  (deliberate — the coverage proof); `wake_traj` re-records where a leg-tick shifts;
  negative control `disposition_apply_matrix.txt` stays byte-identical.

### Phase 2 — crate split (mechanical, goldens HOLD byte-identical)
- **2a:** split the mixed leaf — move the drone wire enums (`FlightInfo`, `CancelOp`,
  `DemandExpired`, `CapacityUpdate`, `DemandRequest`, `DispatchFailure`,
  `DispatchFailureReason`, `FlightDirection`, `FlightDisposition`, `CancelFlightRef`)
  out of `factory-spatial-types` to the drone side; the leaf keeps
  `WorldCoords`/`LocalCoords`/`GlobalPosition`/`WorldGeometry`/`DroneModeConfig` +
  `Fixed` + the metric. **Verified:** `factory-core` has **zero code dependency** on
  those enums (its only leaf `use` imports are
  `WorldCoords`/`WorldGeometry`/`GlobalPosition`/`DroneModeConfig`); the ~3
  references to `FlightInfo`/`FlightDisposition`/the `messages` module in core
  (`drone/mod.rs`, `drone/segment_state.rs`) are **doc-comment intra-doc links**.
  Moving the enums breaks those links and the `cargo doc` deny-broken-links gate, so
  2a must repoint/de-link them (core can't intra-doc-link the drone crate). Pure move
  (same rkyv layout); no version bump.
- **2b:** rename `factory-spatial` → `factory-drone`, `factory-spatial-protocol` →
  `factory-drone-protocol`; update the ~30 import sites
  (server/client/host/protocol); the `factory_spatial::composition` re-export becomes
  `factory_drone::composition`. **`closed_core_boundary.rs` is a forbidden-NAME scan,
  not a whitelist** (codex r1) — update the forbidden driver name
  `factory-spatial`→`factory-drone`. **Byte-identity constraints (codex r1):**
  (i) preserve `SPATIAL_ADDON_TAG`'s numeric value `AddonTag(0)` — it is mixed into
  `state_hash` + save sections (`factory-composition/src/save.rs`) + build-compat
  (`factory-spatial-protocol/src/lib.rs:423`); rename the const, do NOT renumber.
  (ii) the existing `factory-protocol → factory-spatial` edge is a **dev-dependency**
  (`factory-protocol/Cargo.toml:29`), not a normal edge — the rename must NOT introduce
  a new NORMAL `factory-protocol → factory-drone` edge (closed-core proof). Goldens HOLD
  (assert, do not re-record — same posture as Steps 5c-ii / 6a-i).

## 5. Explicit deferral list (inject into the constrained codex review — do NOT let it ratchet these in)
- The occupancy / blockage / pathfinding substrate tier (co-design at combat integration).
- The elevation / 3D-topology "base layer."
- 3D local metric; 3D occupancy / pathfinding mesh.
- A canonical positions table (de-duping the 4 coordinate copies).
- Capability-tier traits (turrets / vehicles / spaceships); any swappable
  `SpatialTopology` trait — promote on the 2nd real impl, not now.
- Combat actually consuming the substrate (its spatial-query API surface) — the
  fixed-point type just won't be designed combat-hostile (combat's `Fx` is Q23.8,
  private, no rkyv; we port the *concept*).

## 6. Per-commit gate (project standard)
```
cargo nextest run --features sanity-check
cargo nextest run --all-features
cargo nextest run -p <spatial/drone crate> --features wake-trace,sanity-check -E 'test(parity)'
git diff --stat <parity goldens dir>          # EMPTY for Phase 2 (mechanical); re-recorded deliberately for 1b
cargo clippy --all-targets --all-features -- -D warnings
cargo clippy --all-targets -- -D warnings
cargo check -p factory-server --no-default-features
cargo tree -p factory-core -e normal           # must still NOT reach the drone crate
```

## 7. Open implementation details
- Q-format fractional-bit count + the `isqrt` scaling that preserves sub-unit
  precision (target: minimal cost-value churn vs today's f32 — smaller deltas =
  smaller golden churn). **The only genuinely-open item.**
- Final crate naming (§3.2).

(Codex r1 resolved the prior overflow + `PROTOCOL`-bump questions — folded into §4.)

## 8. Codex design-review — round 1 (GO, with folds)
Constrained-mandate review (`design-review.md`). Verdict **GO** — 1 BLOCKING + 3 SHOULD,
all source-verified REAL and in-scope, all folded into §4 (none proposed alternative
designs or pulled deferred scope forward — the deferral injection held). Folds:
- BLOCKING (overflow): cost intermediates `i128`/`u128`, not `i64` (§4 1a).
- SHOULD: `PROTOCOL` bump is definite via `StationSpec.coordinates` (§4 1b).
- SHOULD: preserve `SPATIAL_ADDON_TAG = AddonTag(0)` numeric value in Phase 2 (§4 2b).
- SHOULD: `closed_core_boundary.rs` is a forbidden-name scan; the `factory-protocol →
  factory-spatial` weld is a dev-dep (§4 2b).
