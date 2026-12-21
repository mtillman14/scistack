NOTE 1: Don't run entire pytest suites, that's what CI is for. Just run the tests that actually cover the changes made.

NOTE 2: Whenever an issue is encountered, we prioritize adding logging to observe the internals related to the issue, and tests to prevent regression. This could be an error, or just an architectural decision.

NOTE 3: As much as possible and as appropriate, solutions to problems should live in the corresponding scistack layer. Only GUI-related issues should live in the GUI layer.

NOTE 4: It is extremely important that one concept should have one owner, and one or more consumers. Divergence betweeen multiple owners for identical concepts has been one of the most frequent sources of bugs in this project. To fix that, please make sure that every concept has only one owner, so no readers can diverge.

NOTE 5: Follow the design advice at https://grugbrain.dev: complexity is the enemy. Say no to features (or build an 80/20 version), factor code only at natural cut points, keep APIs simple for the common case, prefer integration tests, and understand code before removing it (Chesterton's fence). How these principles map onto this project's rules, and where they don't apply, is in docs/claude/grugbrain-principles.md. Read it before adding to a hot spot (scidb/run/foreach.py, DatabaseManager, PlotStudio.tsx, run_service.py).

This is a software package to facilitate scientific data processing. You should learn more about it by reading the README.md

There are several submodules in this package. Here are the folders that they are in, and their general purpose within the package:

- scifor: The lowest level iteration orchestrator
- scimatlab: MATLAB wrapper
- sciduckdb: DuckDB database layer
- scidb: The core user-facing abstractions
- scicanonicalhash: Canonical hashing of data and function source
- scistacklog: Shared logging facade for every layer
- scistackplot: Spec-driven plotting of long-format tables, with no database
- scistackplotdb: Loads scidb variables and plots them with scistackplot
- scistackstats: Statistics from the same designs a figure draws
- scistackstatsdb: scidb-backed statistics (saved specs, linked plots)
- scistack: Project and environment tooling
- scistack-gui: The GUI's Python backend, its frontend, and the VS Code extension

Each package's folder has a README.md file. When you go to look for implementation details, please start by reading the relevant README.md. If you have sufficient information after that, then please answer the question without exploring additional unnecessary files.

The next place to look for context is the docs/claude folder. This folder contains documentation that was written by you previously, specifically to fill conceptual gaps. If you don't find sufficient information there, then look through the integration tests in each package's tests/ folder. If you have sufficient information after that, then please answer the question without exploring additional unnecessary files. Otherwise, look through the relevant source code.

When you had to go to the tests or source because the READMEs and docs/claude didn't explain a concept, finish the task, then offer at the end to write a docs/claude file that fills that gap for later sessions.

Fially, whenever you encounter a bug and don't know where it comes from, please in your approach consider how we can perform diagnostics, whether with print statements, timing individual steps, etc.

### Skills: when to use each

Each skill owns its workflow; hooks in .claude/settings.json remind you to invoke them, and these lines are the backstop if a hook misses.

- /next-work: when I ask what to work on next (a Haiku swarm over the evidence, you rank, the result is a shortlist).
- /design: when I describe a new feature to build (a Haiku swarm proposes ideas, you judge them, the result is a plan).
- /plan-check: every plan you draft for my approval is written to .claude/plan-name.md and checked with /plan-check before you present it.
- /implement-plan: when I approve a plan and ask you to implement it (all stages, "start the plan", "finish the plan").
- /release: whenever I ask to cut, tag, push or move a release tag.

### Code Intelligence

Prefer LSP over Grep/Glob/Read for code navigation:

- `goToDefinition` / `goToImplementation` to jump to source
- `findReferences` to see all usages across the codebase
- `workspaceSymbol` to find where something is defined
- `documentSymbol` to list all symbols in a file
- `hover` for type info without reading the file
- `incomingCalls` / `outgoingCalls` for call hierarchy

Before renaming or changing a function signature, use `findReferences` to find all call sites first.

Use Grep/Glob only for text/pattern searches (comments, strings, config values) where LSP doesn't help.

After writing or editing code, check LSP diagnostics before moving on. Fix any type errors or missing imports immediately.
