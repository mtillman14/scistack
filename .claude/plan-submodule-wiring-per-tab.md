# Plan: a submodule's outside connections belong to the tab it is placed on

Written 2026-12-23. Status: approved 2026-12-23 with D1a (per tab) and D2a (no tab and differing tabs: neutral colours, Run refuses).
Reverses "One wiring per submodule" (2026-11-03, `docs/claude/submodule-ports.md`).

## Request

Placing the same submodule on two tabs should let each tab connect its own
inputs. On "5x STS", `emgPath_STS` should connect to the `emgPath_6MWT` port of
`preprocess_emg` with no copy. ⎘ Duplicate is only for changing a copy's insides.

Scope call: this plan gives each **tab** its own connections. Two placements of
one submodule on the *same* tab still have to match (D1).

## What happened (scistack-debug.log, 2026-12-23)

| Time | Event |
|---|---|
| 11:49:36 | `emgPath_STS -> preprocess_emg.in__emgPath_6MWT` refused (`PortWiringError`, `layout_service._refuse_illegal_port_wire`) |
| 11:54:28 | `xsensPath_STS -> preprocess_xsens.in__xsensPath_6MWT` refused the same way |

- The connection it clashed with is an input port of another submodule
  (`node:inputPortNode__emgPath_6MWT__71790238`) that holds `preprocess_emg`.
- Also wrong on that tab: at 11:49:32 both new placements were drawn **green**
  with nothing connected. That is 6MWT's status: steps were judged
  "within task=6MWT", because 5x STS states no "Within" of its own.

## Why the refusal can't just be deleted

A port resolves to everything connected to it on every placement. Tested with
the refusal off (two tabs, two PathInputs each, one shared step): the step, asked
from either tab, reads `signal = P1 and P2`, `low_hz = C1 and C2`. Running STS
would also run 6MWT, and with two differing ports would combine STS files with
6MWT settings.

## As built (2026-12-23)

The tab is not passed as an argument. Every request carries it (`_tab`, or the
`X-SciStack-Tab` header); `domain/tabs.py` holds it for the length of the request and
replaces the run request's `tab_id`. Where this text says "a `tab` argument", read that.

## The rule

**A port is resolved for one tab.** Tracing follows only placements reachable
from that tab, at any depth. The tab is the one the user is looking from (first
breadcrumb), which runs already send as `tab_id` for "Within".

| Situation | Before | After |
|---|---|---|
| Connect `emgPath_STS` on 5x STS | refused | connected |
| Run 5x STS | - | reads `emgPath_STS` only |
| Run 6MWT | reads `emgPath_6MWT` | same; nothing re-runs |
| Edit a step inside `preprocess_emg` | both tabs | both tabs |
| Remove the line on 5x STS | steps stay connected through 6MWT | disconnected on 5x STS only |
| `preprocess_emg` opened from 5x STS | 6MWT's colours | 5x STS's colours |
| Submodule run with no tab named, and its tabs differ | - | refused, naming the tabs |

Results don't collide: `task` is a schema key, so STS and 6MWT records are at
different locations of the same variables (`LoadedEMG`, `FilteredEMG`). If two
tabs' inputs cover the SAME locations, the results are two variants, as when one
node is rewired today.

## Stages

All in `scistack-gui`: ports and tabs exist only there.

1. **Resolve for a tab.** `ports.resolve_wiring` takes the placements to follow;
   `effective_edges(db, scope, tab=...)` passes those reachable from the tab.
   Tab-to-placement lookup has one owner, extending
   `key_scope_service._tabs_placing`. No tab = every placement, only for
   readers that ask about the whole project (used Parameters, deletion, node
   identity, key-order suggestions).
2. **Runs.** `tab` goes through `derive_target_for_node`, `no_target_reason`,
   `scope_steps`, `compile_node`, the MATLAB node and pipeline commands and code
   export. A tab's own run uses that tab. Without a tab: use the tabs' wiring if
   they agree, else refuse. Never the combined wiring.
3. **Canvas and status.** `get_pipeline` takes `tab_id`; the frontend sends the
   first breadcrumb. Step colours, own-run matching, disconnected flags,
   placement badges and location counts read that tab's wiring and "Within".
   A placement whose inputs are open on this tab is not green.
4. **Allow the connection.** `placement_conflict` compares placements within one
   tab only. Last, so the line can't be drawn before runs and colours are right.
5. **Docs.** `submodule-ports.md`, `linked-vs-independent-copies.md`,
   `decisions.md`, the `ports.py` docstring, tooltip of ⎘ Duplicate.

## Risks

- **Two owners?** No: `edge_view` stays the one resolver and the tab is an
  argument to it. "Which tab" is shared with "Within".
- **Run history.** One step will have run with two wirings. The node record
  already holds several, but `node_wiring.current_wiring` returns the latest, so
  running STS must not change how 6MWT is drawn. Same for
  `adoption.retire_rewired_edges`, which hides "old" lines after a named script
  run: it must not hide the other tab's. Both get a test before stage 4.
- **A forgotten caller** that passes no tab would mix tabs. A run with no tab
  and differing tabs is refused, so it fails visibly.
- **What the old check caught:** different input, different output, different
  glue across placements. Across tabs: now legal, resolved per tab. Within one
  tab: still refused.
- **Speed:** resolving takes one tab's placements instead of all; one build
  still resolves once.
- **Removed:** the cross-tab refusal and its two "costs accepted" in the docs.

## Logging

- INFO `[edge_view] ports: tab=5x STS, following 2 of 7 placement(s), ...`.
- INFO at run: `[execution] <step>: from tab 5x STS reads emgPath=emgPath_STS`.
- WARN when a run is refused for differing tabs, listing each tab's connection.

## Tests (targeted)

`tests/test_submodule_ports.py`: the two-tab case of the experiment above
(each tab's targets hold only its own inputs, two differing ports never cross);
one tab holding the submodule nested, the other directly (the user's case);
different outputs per tab; removing one tab's line leaves the other connected;
same-tab difference still refused; no tab and differing tabs refused; running
tab 2 leaves tab 1 skipped, green and drawn the same. `TestOneWiring`'s two
refusal tests stay (both placements are on `main`).
Also run: `test_key_scope_api.py`, `test_run_preflight.py`,
`test_node_identity.py`, `test_matlab_pipeline_execution.py`,
`test_pipeline_scopes.py`.

**CI tripwires:** `tools/guard_tests.py`, `get_pipeline` statement budget,
generated API types, bundle freshness (rebuild standalone and webview).

## Not in this plan

- Different connections for two placements on one tab (D1).
- Renaming the port. `emgPath_6MWT` can be renamed to `emgPath` today; the
  rename updates every placement's lines.
- MATLAB runs applying a placement's settings (known gap).

## Decisions

**D1. How far does "its own connections" go?**
- a) Per tab. **Recommended**: covers this case, and matches how "Within" and a
  run already know where they are.
- b) Per placement, also twice on one tab. This is your request read literally.
  It also needs each step compiled once per placement, the generated MATLAB
  script to repeat steps, and step colours per placement.

**D2. Opening a submodule from the sidebar (no tab) when its tabs differ:**
- a) Draw it with neutral step colours; Run says to open it from a tab.
  **Recommended**: never guesses.
- b) Use the first tab that places it.
