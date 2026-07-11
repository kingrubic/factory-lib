# Design-doc review (constrained-mandate adversarial review)

For running two independent adversarial reviewers — an **external** OpenAI Codex pass and an **internal** Claude constrained pass — over a **design document** — a `docs/plans/*` plan or an architecture proposal — **before** implementation. Both run the *same* narrow mandate (below); running them independently buys a corroboration axis (two reviewers agreeing on a flaw is a strong signal) without either being licensed to fan out into completeness. This is the design-lane companion to [`review-checklists.md`](review-checklists.md) + the `/factory-lib-review` skill, which review *code* (a diff). **Do not** use the commit-review skill for a design doc, and do not use this mandate for a code diff.

> **Codex is the sole *external* reviewer here.** Gemini is deliberately excluded from design review — it's too weak on design and just distracts (manufactures noise); it stays in the *commit/diff* lane (the `/factory-lib-review` skill), where line-by-line breadth earns its keep. The Claude constrained pass is *internal* and independent — and it is a **single** reviewer under the narrow mandate, **not** the `/factory-lib-review` domain fan-out (that eight-agent coverage sweep is the wrong instinct for a design; see [The Claude constrained pass](#the-claude-constrained-pass)).

## When to run it & who initiates

**Trigger — the agent flags this; you shouldn't have to ask.** A phase that introduces a *new wire/protocol format, a new cross-crate seam, a genuinely new abstraction, or determinism-sensitive logic* warrants a design review (e.g. a **P2** wire generalization, the topology seam). Mechanical / already-settled phases (P0 save-delegation, P3 handshake) **skip it** — straight to the commit-review skill.

**Initiation — middle path, not auto-launch and not wait-to-be-asked.** The agent grounds the implementation design, **presents it to the user to lock**, and **flags** that it warrants a review. It **checks back before launching** — the review is expensive (multi-round Codex) and the GO gate is the user's. On approval it runs the constrained review, returns findings triaged, and **the user decides GO** — reviewers inform, never gate.

**Sequence:** design → user locks it → constrained design review (Codex + the independent Claude pass, both validating the *locked* design under the narrow mandate) → user decides GO → implement. The "decided framing" lever below depends on the design being user-blessed *before* the review.

## Why a different (narrower) mandate

A reviewer is rewarded for thoroughness. Pointed at a *design*, that instinct manufactures nits and "you could also handle X" — which **ratchet complexity into the design** (each round only adds). Three forces compound it: the reviewer **lacks the deferral context** (so it flags deliberate minimalism as a gap), it **optimizes robustness-in-isolation** (not minimal-sufficient-for-this-phase), and a **GO-gate** ("iterate until it says GO") inverts authority toward satisfying the reviewer.

So a design review must be **constrained**: orient it toward *fatal flaws / soundness / does-it-meet-its-stated-goal*, and away from *scope / completeness / polish* — those are product/architecture calls **you** own, not the reviewer's. The reviewer's high-value zone is correctness (determinism holes, "this won't actually work"); its low-value zone is "could be more general/complete." Aim it at the former.

## The five levers — bake these into every design-review prompt

1. **Inject the deferral list.** Paste the design's "out of scope / deferred / known-limitations" and say: *do NOT flag these as gaps or recommend pulling them forward.*
2. **Reframe the BLOCKING bar.** BLOCKING = *the design is incorrect or will fail its stated goal* — **not** *could be more robust/general/complete.*
3. **Frame the design as DECIDED.** *"These decisions are locked, with rationale (in the doc). Find FATAL FLAWS in the locked design given the constraints and the minimal-sufficient goal. Do not propose alternative designs or scope additions."*
4. **File-don't-fold.** A good-but-out-of-scope finding → a GH issue (the deferral mechanism), never folded into this phase. Acknowledged, not absorbed.
5. **You decide, not a GO-gate.** One round (two if a real BLOCKING surfaces); you triage; you decide GO. Codex informs — it never gates. A "NO-GO on nits" is yours to override.

Triage extends the standing *"verify a must-fix vs source before acting"* rule with **"…and is it in-scope for *this* phase?"** — `BLOCKING` → address; `SHOULD` → judgment; `NIT`/`FUTURE` → file or drop.

## Reusable prompt template

Fill the `<…>` slots once — this filled template is the **shared mandate** handed to *both* reviewers (the Codex pass and the Claude pass). For Codex, save it to `.tmp/design-review-prompt.txt` and pipe to the CLI (same mechanics as `/factory-lib-review` Step 2c: `cat .tmp/design-review-prompt.txt | codex exec -m gpt-5.6-sol -c model_reasoning_effort="high" --sandbox read-only -`, with `dangerouslyDisableSandbox: true`). The `-m gpt-5.6-sol` is the account's codex model — without an explicit `-m`, `codex exec` errors on this account (the default model 400s); use whatever model id the account accepts.

```
You are an adversarial reviewer of a DESIGN DOCUMENT (not code) for factory-lib, BEFORE
implementation. Read <DESIGN_DOC_PATH> in full.

MANDATE — review ONLY for:
  - fatal flaws: the design is INCORRECT, will FAIL its stated goal, or breaks a hard
    constraint (this project: deterministic lockstep / byte-identity where claimed /
    <phase constraints, e.g. "no factory-core change">).
  - soundness gaps that make the design not work as written.
Do NOT review for: nits, style, naming, future-proofing, generality, "you could also
handle X", or scope additions. Those are deliberate product/architecture calls.

DELIBERATELY DEFERRED — do NOT flag these as gaps or recommend pulling them forward:
  <paste the design's "out of scope" / deferred / known-limitations list>

THE DESIGN IS DECIDED. The decisions are locked with rationale in the doc. Find FATAL
FLAWS in the LOCKED design given the constraints and the minimal-sufficient goal. Do not
propose alternative designs.

OUTPUT — one finding per line, tagged:
  BLOCKING — incorrect / will fail its goal. Justify WHY fatal-now (not "would be better").
  SHOULD   — an in-scope soundness improvement.
  NIT      — minor; must not expand scope.
  FUTURE   — valid but out-of-scope; will be FILED as an issue, not fixed now.
Default to GO unless there is a BLOCKING finding. For each BLOCKING, cite the exact
section and why it is fatal-now rather than deferrable.
```

## The Claude constrained pass

In parallel with Codex, launch **one** Claude subagent (via the Agent tool) as an independent internal reviewer. Hand it the *same filled template* — same mandate, same deferral list, same tagged output format (`BLOCKING` / `SHOULD` / `NIT` / `FUTURE`). Launch it in the background first, then run the Codex session in the foreground (same ordering as `/factory-lib-review` Step 2b).

Two things make it worth running alongside Codex rather than redundant with it:
- **Architecture knowledge Codex lacks.** Tell the agent to read `<DESIGN_DOC_PATH>` plus `docs/claude/architecture.md` and the reference docs relevant to the touched subsystem. Its high-value zone is *fit against the real system* and *determinism holes* — judgements that need the surrounding architecture, not just the doc's own text.
- **Independence from authorship.** The orchestrator (main thread) grounded and blessed this design, so it carries confirmation bias. A fresh subagent with no stake in the design is the genuinely adversarial internal read the orchestrator can't give.

**It is one reviewer, not eight.** Do **not** replicate the `/factory-lib-review` domain fan-out here. That sweep optimizes *coverage*, which is exactly the thoroughness instinct this mandate exists to suppress — eight domain agents pointed at a design each feel obliged to surface an in-lane "you could also handle X," ratcheting complexity in. The domain checklists are code-level (borrow splitting, SoA layout, tombstones) and have nothing to bind to in a design doc. One constrained reviewer under the narrow mandate is the whole of it.

> **Opt-in — the minimality critic.** If Codex keeps ratcheting despite the levers, add a *second* Claude subagent with the **inverted** job: find where the design is *over*-built for its stated phase, and where a Codex "you could also handle X" is wrong *because* the thing is a sanctioned deferral. A scope *defender*, not another attacker — the only fan-out aligned with this doc's thesis. Skip it by default; reach for it only when the ratchet actually shows up.

## Codex adversarial rounds

Rounds 2+: challenge each finding, demand specifics, drop undefendable ones — but **the orchestrator decides GO**, and out-of-scope-but-valid findings are filed, not folded. A real round-1 BLOCKING makes round 2 mandatory.

**Round-2 mechanics — prefer a fresh pass over resume.** The cleanest round 2 is a *new* `codex exec` invocation (same command as round 1) with a **self-contained** prompt: restate the round-1 finding + the fix you applied, then ask "(1) is the BLOCKING now closed? (2) did the fix introduce a new fatal flaw?", carrying the same constrained mandate + deferral list. A fresh adversarial read is more rigorous than having Codex rubber-stamp its own prior reasoning, and it sidesteps a `codex exec resume` quirk: `resume --last` rejects `--sandbox` / `-c` placed *after* `--last` (`Usage: codex exec resume --last [SESSION_ID] [PROMPT]`) — if you do resume, global flags must come **before** `resume`.

## Merge, corroborate, decide

Combine both reviewers' surviving findings, deduped. When Codex and the Claude pass **independently flag the same issue, mark it corroborated** — a strong signal (same rule as `/factory-lib-review` Step 3). A single-source finding stays, but note which reviewer raised it. Then the orchestrator triages under the standing rule — `BLOCKING` → address; `SHOULD` → judgment; `NIT`/`FUTURE` → file (never fold) — and **the user decides GO**. Two reviewers inform; neither gates.
