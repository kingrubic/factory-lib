# Implementation plans

In-flight **implementation / workstream planning** docs — phasing, coupling sweeps, migration strategy, effort estimates, review findings, issue maps. These are grounded in the current code (file:line refs) and **rot fast**.

**Lifecycle: prune on completion.** When a workstream wraps, distill its enduring *architecture* into [`docs/claude/`](../claude/) (the durable design-of-record home, maintained, maintenance-clauses) and **delete the plan here.** A plan that outlives its workstream is noise.

Distinct from `docs/claude/`:

| | `docs/claude/` | `docs/plans/` (here) |
|---|---|---|
| Content | architecture / how-it-works | implementation plan / how-we-get-there |
| Rot | low; worth the upkeep | high; expected |
| Policy | maintain | **prune when the workstream lands** |

## Current plans

- [`addon-decouple-182.md`](addon-decouple-182.md) — the addon/mod framework + pluggable-topology design plan for [#182](https://github.com/richkcho/factory-lib/issues/182) (under umbrella #150). The **as-built** framework (P0–P3) is already distilled in [`docs/claude/addon-architecture.md`](../claude/addon-architecture.md); this plan stays as the design-of-record for the deferred **#188** multi-addon machinery (`compose_addons!`, generic server, multi-addon save/hash/resync folds, the topology axis) until it lands, then folds into that doc and is pruned.
- [`segment-entity-cap-211.md`](segment-entity-cap-211.md) — the entity-cap contract plan for [#211](https://github.com/richkcho/factory-lib/issues/211) (under design umbrella [#210](https://github.com/richkcho/factory-lib/issues/210)): typed errors on segment-local u16 id-space exhaustion (today the append branches silently mint the `NONE` sentinel then wrap) + live-count/headroom API. **Design LOCKED (D1–D17), codex design-review GO (6 rounds), re-anchored post-#212 — READY FOR S1.** Sessions: S1 capacity substrate → S2 `commit_inner` ingress guard (`PROTOCOL_VERSION` 45→**46**) → S3 fluid/segment-id/accessor lanes → S4 matrix + distill. Distills into `architecture.md`/`api-guide.md`/`id-generation.md` capacity notes on completion; this plan is then pruned.

*(The [#198](https://github.com/richkcho/factory-lib/issues/198) dimensional-storage plan landed D0–D4 and was pruned; its architecture lives in [`docs/claude/dimensional-storage.md`](../claude/dimensional-storage.md) + the taxonomy in [`docs/claude/out-of-band-consumers.md`](../claude/out-of-band-consumers.md). The [#192](https://github.com/richkcho/factory-lib/issues/192) construction-depots plan landed P1a+P1b and was pruned; its architecture lives in [`docs/claude/construction-subsystem.md`](../claude/construction-subsystem.md), with forward work filed as #205/#206/#207. The [#191](https://github.com/richkcho/factory-lib/issues/191) power-buffer convergence plan landed P1a/P1b/P2a/P2b — one segment-local consumer-agnostic buffer; the world tier retired — and was pruned; its architecture lives in the existing power/boundary docs: [`out-of-band-consumers.md`](../claude/out-of-band-consumers.md), [`closed-core-boundary.md`](../claude/closed-core-boundary.md), [`architecture.md`](../claude/architecture.md), [`construction-subsystem.md`](../claude/construction-subsystem.md). The [#212](https://github.com/richkcho/factory-lib/issues/212) generic-`Slot` plan landed P0–P5 — `factory-core`'s substrate container family de-stationed to `SlotBank`/`Slot`, `StationSpec` split into `SlotBankSpec{config}` + a `factory_spatial::TransportSeed` consumer seed (SAVE 40 / PROTOCOL 45 / SPATIAL 40, byte-identical canonical state) — and was pruned; the substrate vocabulary lives in [`closed-core-boundary.md`](../claude/closed-core-boundary.md). The flatten alternative (dissolve the bank grouping) was rejected on evidence and filed as [#213](https://github.com/richkcho/factory-lib/issues/213).)*
