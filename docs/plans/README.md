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
- [`combat-seam-latency-tiers.md`](combat-seam-latency-tiers.md) — the out-of-band substrate-consumer seam (combat support) + per-op apply-latency tiers for [#186](https://github.com/richkcho/factory-lib/issues/186) (under umbrella #150; supersedes #182's in-band "P4" for combat — deferred, no consumer). Distills to `docs/claude/` on completion.
