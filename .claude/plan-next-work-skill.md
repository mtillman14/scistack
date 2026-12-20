# Plan: a /next-work skill (a Haiku swarm proposes what to work on next, Opus/Fable ranks)

## What you asked for
A skill that suggests what SciStack's next work should be, weighing feature completeness (what's missing that users need most), performance (the slowest or most-used paths), security (if it matters here), bugs (including code that doesn't do what you intended, given SciStack's goal of being a scientific workflow tool), maintainability, whether the chosen solution fits the task, and everything else a good designer weighs. Scope call: it ends with a ranked shortlist, not a plan. Picking an item hands off to /design (a feature) or a normal plan (a fix).

Example: you type "/next-work, I have about two weeks". You get maybe 6 ranked items, such as (a made-up illustration, not a finding): "1. Slow load in the plot panel: `scistack-debug.log` shows N seconds in load_all on the 6MWT data; value high, effort small → plan." Each item names its evidence, and below the list is every idea that was dropped, with the reason.

## Stage 1: one owner for the swarm steps
- Move the swarm mechanics out of `/design` (agent type, model, reply format, how ideas are judged, the round limit) into `docs/claude/haiku-swarm.md`.
- `/design` and `/next-work` each keep only their own angles and output, and point to that doc. Otherwise the two copies would drift (NOTE 4).

## Stage 2: write `.claude/skills/next-work/SKILL.md`
1. **Intake (optional, one question).** Do you have current goals, a time budget, or an area to focus on? Your answer shifts the ranking. No answer is fine.
2. **Evidence pack.** I collect this before any agent runs, because the risk here is ideas with nothing behind them:
   - errors, warnings and slow timings from `scistack-debug.log`
   - `git log` for the last 60 days: files with many `fix:` commits are hot spots
   - live plans in `.claude/` (not `archive/`): unfinished stages, "Not in this plan" items, open decisions
   - the hot spots and backlog in `grugbrain-principles.md`
   - the stated goals in the README and package READMEs
   - skipped and xfail tests, and TODO/FIXME comments
3. **Swarm, 8 angles:** feature completeness, performance, security (the agent first decides whether there is a real threat for a local desktop tool, e.g. the GUI server's port, the VS Code webview, file paths; "none" is a fine answer), bugs and mismatches with your intent, maintainability (two owners, hot spots), fit of the solution, tests and logging gaps, and docs and new-user experience.
4. **Judge.** I drop any idea without evidence I can verify. An idea that an existing plan already covers becomes "already planned in X", not a new item. I lean toward cutting.
5. **Round 2.** For the top ~8 candidates only, I ask the relevant angles for an effort estimate and risks.
6. **Output.** A ranked shortlist of 5–7 items. Each has: what it is, why now, the evidence, value (H/M/L), effort (S/M/L), and the next step (/design or a plan). Plus an "Ideas considered" list. Saved to `.claude/next-work-YYYY-MM-DD.md`.

## Stage 3: wire it in
- CLAUDE.md skills list: "/next-work: when I ask what to work on next."
- `skill-trigger-reminder.sh`: trigger on "what should we work on next", "what next", "next work" and "roadmap".

## Layer, logging and CI tripwires
- Only `.claude/`, `docs/claude/` and CLAUDE.md change. No package code, no CI tripwires.
- The evidence pack and the "Ideas considered" list in the saved file record what the skill saw and how it judged.

## Tests
- Hook: sample prompts fire for /next-work, and stay silent for a bug-fix prompt and a code question. The existing triggers still fire.
- Dry run: one real /next-work run. You judge whether the shortlist is worth acting on.

## Risks
- Two owners: Stage 1 removes the duplicate copy of the swarm steps.
- History leaking in: old plans could resurface ideas that are already done. Only live plans are read, and each "already planned" item names its file so you can check it.
- Cost: there are 315 live plan files. Agents grep them for open decisions instead of reading them all. That is also a sign that finished plans aren't being moved to `archive/`, which could itself become a /next-work item.
- Fake precision: H/M/L ratings, not numeric weights.
- Deleted: steps 3–5 of `/design` move to the shared doc, with no change in what they do. The rest of the plan only adds files.

## Not in this plan
Doing any of the work it suggests; /diagnose; archiving finished plans.

## Decisions
- D1. Name: **/next-work (recommended)**, or /roadmap. Reason: it suggests the next step; it doesn't keep a roadmap.
- D2. Where the swarm steps live: **`docs/claude/haiku-swarm.md` (recommended)**, or `/next-work` pointing at `/design`'s sections. Reason: a doc both skills use stays put when one skill is edited.
- D3. Weighting: **H/M/L ratings, plus your intake answer to shift the ranking (recommended)**, or numeric weights per criterion. Reason: numbers would suggest a precision Haiku estimates don't have.
- D4. Where the shortlist goes: **a dated file in `.claude/` (recommended)**, or only in the chat reply. Reason: you can comment on it, and the next run can see what was already suggested.
