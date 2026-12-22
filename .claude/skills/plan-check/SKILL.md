---
name: plan-check
description: Review a freshly written SciStack plan before showing it to the user - plain wording, decisions with recommendations, one owner per concept, live state over history, simplest version, logging and targeted tests. Use right after writing or rewriting a plan file (.claude/plan-*.md or the review scratchpad plan), or when the user asks to review or adversarially review a plan.
argument-hint: "[path to the plan file]  (default: the plan written last)"
---

# Check a plan before presenting it

The project rules live in CLAUDE.md and `docs/claude/grugbrain-principles.md`.
This skill doesn't restate them. It lists the questions this user has actually
asked about past plans, so the plan answers them before they have to ask.
Revise the plan in place, then present it.

## 1. Restate the request

Open with two or three sentences that restate what the user asked for, in their
own terms. Where you made a scope call ("X is out of this plan"), say so here.

## 2. Wording

The user has stopped to ask what a plan meant more often than for any other reason.

- Read every sentence that describes behaviour, and ask whether someone who
  didn't write the code could tell what they will see.
- Name the internal terms your plan uses ("role word", "level picker",
  "superseded option set"). Replace each with what it does, or define it once.
- Give a concrete before/after example for every behaviour change, built from
  the user's own data where possible (their ROM / 6MWT tabs, their node names).
- Phrase questions so that "yes" means one clear thing.

## 3. Decisions

- End with numbered decisions (D1, D2…). Each one gets options, a
  **recommended** option and a one-line reason. The user usually answers
  "follow your rec" or "1. yes 2. no".
- Don't add a decision the user already settled earlier in the conversation.

## 4. Adversarial pass

Answer each question in the plan, briefly (a "Risks" section):

1. **Two owners?** Does anything in the plan keep or create a second
   source for one concept (two functions, two UI places, GUI state shadowing
   the database)? If so, the plan removes one of them.
2. **History leaking into live state?** Could any reader, chip, port list or
   default pick up an old, overwritten or cleared value that the user didn't
   ask for? A missing value is an error, never a fallback to an older value.
3. **Simplest version?** Is there a plainer rule, such as the order the data
   was saved in, or what the user literally proposed? If the plan changes the
   user's proposal, say so and why, and offer the literal version.
4. **Database or Python?** Could work move into DuckDB/SQL instead of Python?
5. **New bug classes?** List any the plan could introduce.
6. **What gets deleted?** List the UI, code paths and arguments that become
   obsolete, and remove them in the plan. Say what functionality, if any, is lost
   (Chesterton's fence). No migration or back-compat code: the project is in beta.
7. **Replacing a check or rule?** List every situation the old one catches
   (read its code, not only its tests) and say how the new one answers each.
   Plan a test that compares the two before the old one is deleted
   (`/implement-plan` step 1 has the method and the situations usually missed).
8. **Layer:** Is each change in the lowest scistack layer that owns it (NOTE 3)?

## 5. Required sections

- **Stages**, each independently testable, with the scistack layer named.
- **Logging** (NOTE 2): which log lines make this behaviour visible in
  `scistack-debug.log`. The user diagnoses almost everything from that log.
- **Tests (targeted)**: the regression tests to add, and the existing test
  files that cover the change. Name the files.
- **CI tripwires**: `tools/guard_tests.py` (always), and the other procedural
  tests this change could trip (scidb
  boundary imports / `SUPPORTED_MODULES`, LogTable validation, statement
  budget, golden snapshots, bundle freshness, browser journeys).
- **Not in this plan.**

## 6. Save and present

Save the plan to `.claude/plan-<name>.md` (CLAUDE.md). Present a short
summary, then the decisions. Don't start implementing.
