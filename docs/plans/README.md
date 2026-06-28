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

- [`addon-decouple-182.md`](addon-decouple-182.md) — the addon/mod framework + pluggable-topology design plan for [#182](https://github.com/richkcho/factory-lib/issues/182) (under umbrella #150). Architecture distills to `docs/claude/addon-architecture.md` on completion; this plan is then pruned.
- [`dimensional-storage.md`](dimensional-storage.md) — design (reviewed; tracker [#198](https://github.com/richkcho/factory-lib/issues/198)) for the universe-wide shared item pool as the first lib-resident **out-of-band addon**. Establishes the in-band/out-of-band addon taxonomy; per-item-type bucket ledger (crate-owned, advisory) + settle-at-apply `Immediate`-lane endpoint deltas + a client mirror. Only core change is the per-slot `SlotFilter`. Taxonomy distills to `docs/claude/out-of-band-consumers.md` on completion.
