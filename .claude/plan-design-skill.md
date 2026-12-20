# Plan: a /design skill (a Haiku swarm brainstorms, Opus/Fable judges)

## What you asked for
When you start a new feature, you describe it and why you want it. A swarm of Haiku agents then proposes ideas covering every part of the work: architecture, security, performance, fitting into existing code instead of duplicating it, and matching your vision. Opus/Fable keeps the good ideas, drops the bad ones and repeats until the plan is solid. Out of scope here: /diagnose, which comes later and reuses the same swarm steps.

Changed from what you proposed: you asked me to kill Haiku agents the moment they start producing bad ideas. I can't see a subagent's output until it finishes, so instead each agent gets a tiny, tightly scoped task, and I drop bad ideas between rounds. This is the closest version I can actually run.

Example: you say "add a CSV export to the plot panel, because reviewers want the raw numbers". Today I would write the plan alone. With /design, the reuse agent finds an existing export helper to build on, the security agent flags file-path handling, the simplicity agent proposes exporting only the visible series, and I keep or drop each idea. You get a plan, plus a list of the ideas I kept and dropped, each with its reason.

## Stage 1: write `.claude/skills/design/SKILL.md`
1. **Intake.** You describe the feature and its motivation. I restate it in 2–3 sentences and ask only the questions whose answers would change the design. Nothing launches until you say "go".
2. **Context pack.** I read the relevant READMEs, `docs/claude`, `grugbrain-principles.md`, and the code that already owns related concepts (found with LSP `findReferences`). I give each agent a list of files to read, not my conclusions.
3. **Swarm round.** About 7 agents run in parallel, read-only (Explore type, model haiku). There is one per angle: layer and architecture, reuse and who owns it, security, performance and whether the work can move into DuckDB, logging and tests, alignment with your vision and the user experience, and simplicity (the 80/20 version and what to delete). Each agent gets your words verbatim and returns at most 3 ideas, each with its reason and the files it touches.
4. **Judge.** Before keeping an idea, I check any claim it makes about existing code (does that function really exist? is it really the owner?). I lean toward cutting. Every dropped idea gets a one-line reason.
5. **Repeat.** Round 2 (and at most a round 3) re-sends only angles that came back thin or ideas that conflict, and adds the ideas kept so far to the agents' instructions.
6. **Output.** A plan in the sections `/plan-check` already requires, plus an "Ideas considered" list (kept and dropped, with reasons). Conflicts that depend on your vision become decisions (D1…). Then `/plan-check` runs, and you see the plan.

## Stage 2: wire it in
- CLAUDE.md skills list: "/design: when I describe a new feature to build."
- `skill-trigger-reminder.sh`: trigger on phrasing like "new feature", "let's design", "we're going to implement".
- `plan-check-reminder.sh` matches `*/scratchpad/plan-for-review.md` but not this sidebar's `plans/*-drafts/plan-for-review.md` path, so add that path too.

## Layer, logging and CI tripwires
- All changes live in `.claude/` and CLAUDE.md. No scistack package code changes, so this can't trip the scidb boundary, LogTable, snapshot or bundle-freshness tests, and nothing is deleted.
- There's no `scistack-debug.log` line to add. Instead, what happened during the swarm is visible in the "Ideas considered" list, which makes the judging something you can check.

## Tests
- Hook tests: pipe sample prompts (JSON) through both hook scripts and confirm which fire and which stay silent.
- Dry run: one real small feature from your backlog, with you judging whether the result was worth the cost.

## Risks
- Feature creep from 7 idea generators: the simplicity angle and my bias toward cutting work against it.
- Haiku making things up about the codebase: step 4 checks the claims.
- Two owners: /design must not restate `/plan-check`'s required sections; it points to them.
- Cost: about 7 Haiku agents × 2–3 rounds per feature. Skip /design for small changes.

## Not in this plan
/diagnose; a /code-review step in /implement-plan; /doc-note. Once approved, this plan is copied to `.claude/plan-design-skill.md`, as CLAUDE.md asks.

## Decisions
- D1. How to run the swarm: **plain parallel Agent calls (recommended)**, or a Workflow script. Reason: I have to judge between rounds anyway, so a script only adds code to maintain.
- D2. Name: **/design (recommended)**, or /swarm-plan. Reason: name the step, not the technique.
- D3. Where the dropped ideas go: **an appendix in the plan (recommended)**, or a separate file. Reason: one place to review.
- D4. When /design runs: **only on feature requests you describe (recommended)**, or on every plan. Reason: cost and noise on small fixes.
