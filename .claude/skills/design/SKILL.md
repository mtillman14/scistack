---
name: design
description: Design a new SciStack feature with a Haiku swarm - restate the user's feature and motivation, build a context pack, run read-only Haiku agents in parallel (one per angle - architecture, reuse, security, performance, logging/tests, vision, simplicity, race conditions, where the work runs), keep or drop their ideas, repeat up to 3 rounds, then write the plan and run /plan-check. Use when the user describes a new feature to build ("new feature", "let's design", "we're going to implement"). Not for bug fixes or small changes.
argument-hint: "[feature description and motivation]  (default: the user's last message)"
---

# Design a feature with a Haiku swarm

CLAUDE.md owns the project rules. `/plan-check` owns what a plan must contain.
This skill only produces the ideas that go into the plan, and the record of
which were kept or dropped. Don't restate either one here.

The swarm generates ideas; you (Opus/Fable) are the only judge. The user is the
judge of anything that depends on their vision.

## 1. Intake

- The user describes the feature and, usually, why they want it. Keep their
  words verbatim: every agent gets them, not your summary.
- Restate the request in 2–3 sentences in the user's terms.
- Ask only the questions whose answers would change the design. If there are
  none, say so.
- Don't launch the swarm until the user confirms ("go", "yes").

## 2. Context pack

Follow CLAUDE.md's reading order (README → `docs/claude` → tests → source) and
stop as soon as you know enough. Also read `docs/claude/grugbrain-principles.md`.
Find the code that already owns the concepts the feature touches (LSP
`workspaceSymbol`, `findReferences`).

The context pack is a list of file paths with one line each about why they
matter. Give agents paths to read, **not your conclusions or your preferred
design**: an agent handed a hypothesis tends to return it confirmed.

## 3–5. Swarm

Run the swarm as `docs/claude/haiku-swarm.md` says (rounds, reply format,
judging, round limit). Read it now if you haven't this session. This skill adds
only:

**Pack:** the context pack from step 2.

**Angles (9, the most a round allows: to add one, merge or drop another):**

1. **Architecture and layer:** which scistack layer should own each part (NOTE 3)?
2. **Reuse and ownership:** what already exists that this should extend instead
   of duplicate? Who owns each concept today (NOTE 4)? This agent must search the code.
3. **Security:** file paths, user-supplied code or expressions, data exposure.
4. **Performance:** cost at real data sizes: how often it runs, how much it
   reads and transfers, what can be cached or skipped. Where the work runs is
   angle 9's.
5. **Logging and tests:** which `scistack-debug.log` lines and targeted
   regression tests make this observable (NOTE 2)?
6. **Vision and user experience:** does each part serve the motivation the user
   gave? What would the user actually see?
7. **Simplicity:** the 80/20 version, what can be cut, and what existing code
   becomes obsolete (grugbrain).
8. **Race conditions:** what can overlap or arrive out of order, and what goes
   wrong if it does? Check the GUI server's request threads, run and plot-save
   worker threads, the shared DuckDB connection and its transactions, a second
   process on the same database (MATLAB, another session), and the frontend
   (late replies overwriting newer ones, edits during a run or refresh). Each
   idea names the two actions, the order that breaks, and the existing lock,
   transaction or sequence check to reuse. "None" if nothing is shared.
9. **Where the work runs (DuckDB, Python or GUI):** for each computation, rule
   and piece of state in the feature, which of the three should do it, and why?
   Consider how much data would cross each boundary, who else needs the result
   (MATLAB and SQL viewers see only what is in the database), and whether the
   GUI would be re-deriving a fact the backend already knows. Angle 1 picks the
   package that owns the code; this one picks where it executes. Start from
   `docs/claude/duckdb-owned-state.md` and `docs/claude/append-only-database.md`.

**Reply field added:** none.

## 6. Output

Write the plan with the sections `/plan-check` requires, built from the kept
ideas, and add an **Ideas considered** section: every idea, its angle, kept or
dropped, and the reason. That section is the record of the swarm: the user can
check your judging and rescue a dropped idea.

Then run `/plan-check` on the plan and present it. Don't start implementing.
