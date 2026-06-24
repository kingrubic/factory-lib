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
- [`eager-apply-projection-176.md`](eager-apply-projection-176.md) — the eager-apply render-side state-projection plan for [#176](https://github.com/richkcho/factory-lib/issues/176) (container gap + reconfig + removal ghosts; evolve `OverlayService` into a state-projection layer). Locked design, Codex GO (2 rounds), paused before coding. Architecture distills to `docs/claude/overlay.md` on completion; this plan is then pruned.
