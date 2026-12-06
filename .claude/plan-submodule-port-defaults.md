# Plan: default values on submodule input ports

*Drafted 2026-12-05. Status: considerations and decisions, awaiting the user's
answers to §9 before any staging. Concept doc to update afterwards:
`docs/claude/submodule-ports.md`.*

## Goal

An input port on a submodule may carry a default value. A placement whose port
nothing is connected to runs with the default. A placement whose port is
connected uses the connection, and the default stays stored and visible. A port
with no default and no connection behaves as today (🔌 badge, step blocked,
skip report names the port). This makes a submodule usable as soon as it is
placed, which is the point for sharing.

## What exists today (the facts this plan builds on)

- A port is an input node on the inner canvas (`inputPortNode`). It owns the
  port's name, and its height sets the order (`ports.ports_of_scope`). A port
  has no kind or type. What it is depends on what is connected to it.
- `ports.resolve_wiring` traces outside -> port -> inside into resolved
  connections. An input port whose inner targets nothing reaches goes into
  `Wiring.open_inputs` as `{(node, argument)}`. Every consumer reads that:
  `_wiring_blocker` (can't run), `disconnected_report_entries` (skip report),
  `hidden_wirings` via `EdgeView.open_arguments` (not "disconnected"),
  `open_ports_of_placement` (🔌 badge), `runnable_routes` (⚠ vs 🔌 severity).
- **One wiring per submodule.** A port's connections are the union of all its
  placements' connections. Placements differ only by `binding` (`params`,
  `key_map`, `iterate`).
- `_refuse_params_on_ports`: `binding.params` may not set an argument a port
  feeds. One value, one owner.
- Ports never reach identity. `wiring_id` hashes variable inputs, outputs and
  PathInputs, not constants. `parameter_names` is recorded but never identity
  (`foreach_call.py`). So a Parameter feeding `fn.cutoff` with value 10 records
  the constant `cutoff=10`, which is the same identity as any other 10.
- "Default" already means three things, each with its own owner:
  | Concept | Owner | Applies to |
  |---|---|---|
  | Function signature default | `scifor.signature.function_arguments` | an argument nothing feeds: the function's own default applies, **not recorded as a constant** |
  | Step value (⚙ Tunables) | `library_service.unwired_step_values`, set via `binding.params["fn.arg"]` | an unwired argument that has a signature default. Setting it adds a constant, which is a new variant even at the same value |
  | Library Parameter default | `read_library(...).parameter_defaults`, `declare_requirements` | a project Parameter declared when a library is placed |
  A port default would be the fourth. §6 keeps them from overlapping.

## 1. What a default can be

| Kind | v1? | Why |
|---|---|---|
| A literal value (number, string, bool, list, dict) | **Yes** | The common case: `fs = 2000`, `config = {...}`. It is the same set of values a Parameter holds, so the GUI can reuse the Parameter value editor |
| A reference to a project Parameter | No (later) | A shared submodule can't assume the recipient's Parameter names. Connecting a Parameter node already does this |
| A variable type ("load `RawEMG` if nothing is connected") | No | It works like a connection hidden inside the definition. Variable types are project-specific |
| A PathInput | No | Already covered: put the PathInput inside the submodule (a library that loads its own data) |

**Legality rule:** a default is allowed only when every inner target of the
port is a **function argument**. A port that feeds a variable node (the
`C (from B)` extract row) can't take a literal. Owner: one function in `ports`
(`default_target_reason`), used by the setter, which refuses, and by the
resolver, which ignores the default and WARNs if an inner edit later makes it
illegal.

**One value, not a sweep.** A default is a single value. A list is one
list-valued constant, not an `EachOf`. Anyone who wants variants connects a
Parameter. This keeps "placing a submodule" from quietly running N variants.

## 2. Where it lives (one owner)

On the input node itself, next to its name and order, because it belongs to the
submodule definition and every placement shares it. Stored in the node's saved
config. Check whether `_node_config` / `_SAVED_CONFIG_KEYS` or the manual-node
meta is the right home, so that rehydration, Duplicate, export/import and
library snapshots all copy it.

- **Reader:** `ports_of_scope` returns each input's default, e.g.
  `{"inputs": [{"name", "default", "has_default"}], ...}`, or a sibling
  `ports.port_defaults(scope_id, manual_nodes, hidden)`. Pick one. Every
  consumer reads through it.
- **Writer:** `layout_service.set_port_default(node_id, value | CLEAR)`,
  undoable, broadcasts `dag_updated`. `None` is a valid default value, so
  "no default" must be a separate state.
- **Consequences:** a default is part of the definition, so it changes
  `canvas_snapshot.signature` and the library `definition_hash`. ⎘ Duplicate
  copies it. Hiding the port node removes it along with the port.

## 2a. How a default gets set (user question 2026-12-05)

**Only by a person, never by a run.** A run doesn't write a default. The
sidebar offers values the user can pick, and seeding (D3) happens once, when the
port is created.

Why a run must not set one:
- A default is part of the submodule definition. Writing it during a run would
  change `definition_hash` and the canvas signature as a side effect, and a
  library would ship a value nobody chose.
- "Whichever run came first" depends on order. Two placements, or a sweep,
  would race for it.
- It hides the open-port signal. A port never connected on purpose would stop
  showing the 🔌 badge once something had run through it.

**The input node gets a sidebar panel.** Today `nodeSelection.SIDEBAR_NODE_TYPES`
leaves out port nodes "on purpose". As far as I can tell that was only because
there was nothing to configure. `inputPortNode` joins the list and
`outputPortNode` stays out. The Sidebar.tsx parity test covers both lists.

Panel contents, top to bottom:
1. **Default:** the current value, an editor (the Parameter value editor), and
   Clear. This is the only control that writes (`set_port_default`).
2. **Now feeding:** what the port resolves to right now (a connection on some
   placement, its default, or nothing), from `Wiring`. This is the same text the
   placement's handle shows.
3. **Suggested values**, each with a **Use as default** button:
   - **Connected now:** the values of what's connected, when it is a Parameter
     or another literal source. A multi-valued Parameter lists each value.
   - **Used before:** the distinct values recorded for the argument(s) the port
     feeds, with record counts. Because ports never reach identity, this also
     includes runs from before the submodule was extracted.
   - **Function default:** the shared signature default, if there is one (the D3
     seed, shown again so it can be restored).
   A port feeding several arguments shows a value under each argument it was
   used for, and marks the values all of them agree on.

**Owners:**
- History values are read through scidb's
  `provenance.query.function_variant_configs` (its `constants`), per target
  argument, deduplicated with `constants_identity_key`. No second history query
  in the GUI (NOTE 3/4).
- The port's targets come from `resolve_wiring`'s walk from the input node, the
  same walk that fills `defaulted_inputs`.
- One read-only endpoint, `get_port_default_info(node_id)` → `{default,
  has_default, feeding, suggestions: [{value, source, arguments, records}]}`,
  plus the writer. Prefer adding to an existing node-info handler if one fits
  (front-end rule: keep the endpoint count down).

**Logs:** `[ports] port_default_info <sub>.<name>: N suggestion(s) (connected
a, history b, signature c)` DEBUG. Frontend `console.debug` on Use-as-default.

**Tests:** 14. suggestions after a run include the run's value with its count.
15. a value recorded before extraction appears after it. 16. Use as default
writes it, and a later run's value doesn't change it. 17. clicking an input node
opens the panel and an output node doesn't (frontend `node --test`).

## 3. Resolution: connected > default > open

The rule, per (inner node, argument) a port feeds:

1. **A connection reaches the port** (on any placement, under one wiring): the
   connection feeds the argument. The default is kept and shown as overridden.
2. **No connection, port has a default:** the argument gets the default as a
   **constant**.
3. **No connection, no default:** today's open-port behaviour, unchanged.

**Owner:** `ports.resolve_wiring`. Add
`Wiring.defaulted_inputs: dict[(node, argument), (port name, value)]` and keep
`open_inputs` for case 3 only. Because every existing consumer reads
`open_inputs`, the blocker, badge, skip report, disconnected check and
runnable-route severity all treat a defaulted port as fed, with no edits to
each of them. `runnable_routes` must count a defaulted input as a route start,
the same as an input node.

**Injecting the value for a run:** find the one place where a Parameter edge
becomes a step constant (edge_resolver bindings -> `build_run_inputs` /
`build_backend_pipeline`) and have it also read `EdgeView.defaulted_inputs`.
The binding kind should be `constant` with the value, not a fake Parameter, so
nothing looks up a declared name that doesn't exist. Locating that spot is the
first task of staging.

### The per-placement catch (one wiring)

Connections are a union across placements, so **"placement A is connected,
placement B uses the default" can't be expressed.** If A connects `fs`, B also
gets A's source. The default applies only when **no** placement connects the
port. This follows from the one-wiring decision of 2026-11-03, and the way out
is the same: ⎘ Duplicate. Two follow-on display rules:

- `open_ports_of_placement` already works per placement, from what this canvas
  draws. A port B doesn't draw but A connects is not "using its default", so the
  placement must not say it is. The badge and the port label read the
  **resolved** source (connection / default / open) from `Wiring`, not from this
  canvas's lines.
- A defaulted, unconnected port is **not** a 🔌 error. Show it neutrally, e.g.
  a dimmed `fs = 2000` on the handle.

**Per-placement values without a connection** would need a defaulted, unconnected port to
become a ⚙ tunable: `binding.params` keyed by port name, refused while
connected (this extends `_refuse_params_on_ports`, it doesn't contradict it).
See decision D2.

## 4. Identity and variants

- **Ports stay invisible to identity.** A default enters as a constant under the
  inner function's **argument** name, the same as a Parameter-fed value. So:
  - default `10` -> later connect a Parameter `{10}`: **same identity, nothing
    re-runs.**
  - Parameter `{10, 20}`: 10 skips, 20 runs as a new variant.
  - connected -> disconnected while the default equals the old value: skips.
  This is the strongest correctness property of the feature and gets a test.
- **`wiring_id` doesn't move.** Constants aren't in it, so adding, changing or
  removing a default never moves a node id, a saved position or intent.
- **Changing a default makes a new computation** for every placement that uses
  it. Old records stay as an older variant (no migration in beta). A library
  update that changes a default does the same downstream. Consider an INFO line
  when a library update changes a port default.
- **Port default vs signature default.** A port default is always recorded as a
  constant, because the definition can change it later and identity has to
  follow. So a port default equal to the inner function's own signature default
  is still a different variant from leaving the argument unwired. This is the
  same accepted behaviour as step values, and it should be documented.
- **Non-scalar defaults:** a dict or list default must go through
  `constants_identity_key` (the guard test already catches hand-built keys).
  Tests use a dict default.
- **MATLAB spelling:** `declared_spelling` only fixes *declared* Parameters. An
  integer default emitted to MATLAB comes back as `6.0`, so Python and MATLAB
  would record two variants. Either emit integers so they round-trip, or accept
  and document it. The flattened MATLAB script carries step constants already,
  so a default needs no binding support (unlike the known `binding` refusal).

## 5. Nested submodules

Outer port P (default 5) -> inner placement port Q (default 10) -> `fn.arg`:

| P | Result |
|---|---|
| connected | P's source |
| open, default 5 | 5. The outermost default wins because it is the definer closest to the user |
| open, no default | Q's default 10 |
| open, Q also no default | open (case 3), badge on the outer placement |

`resolve_wiring` walks every input-port node already. Precedence is "first
default met walking inward from the outermost open port". Test every row.

## 6. Keeping the four "defaults" apart (NOTE 4)

- An argument a port feeds is **never** a step value. That already holds,
  because the inner port -> fn edge is drawn, so `unwired_step_values` skips
  it. Pin it with a test so a defaulted port doesn't show up twice in ⚙.
- The port default is the only owner of the value of a port-fed argument when
  nothing is connected. `binding.params` still can't set it, unless D2 says
  yes, and then only through the port's name, never `fn.arg`.
- **Signature defaults as a starting value:** when a port is created
  (extract or manual) and every target argument shares one signature default,
  pre-fill the port default with it. It's a copy at creation time, explicit
  from then on, with no live link (D3).

## 7. Surfaces that need to know

| Surface | Change |
|---|---|
| Input node on the inner canvas | Shows/edits the default (Parameter value editor) |
| Placement port handle | `name = value` dimmed when the default is in use, struck or "overridden" when connected |
| 🔌 / ⚠ badges | Defaulted ports aren't open (comes free from `open_inputs`) |
| ⚙ Tunables | Read-only row "port default", or editable (D2) |
| Run / plan preview / skip report | Free via `open_inputs`. Run log names the default used |
| Python code export | Emits the default as a literal constant in `for_each` |
| MATLAB command/export | Same, see the spelling note in §4 |
| Pipeline export/import, library snapshot | Carry the default. Check `pipeline-import-identity.md` |
| Extract to submodule | Sources stay outside, so the port starts connected. Optionally seed the default from a single-valued Parameter source (D3) |
| Undo/redo | `set_port_default` is undoable |

## 8. Logging and tests (NOTE 2)

**Logs**
- `[ports] resolve_wiring(<sub>): port <name> -> <fn>.<arg> uses default <repr> (nothing connected)`, INFO once per resolve.
- `[ports] port <name>: connection overrides default <repr>`, DEBUG.
- `[ports] port <name>: default ignored, target <node> is not a function argument`, WARN.
- `[layout_service] set_port_default <sub>.<name>: <old> -> <new>`, INFO.
- Run log: the constant's source is "port default" so a surprise value can be
  traced.

**Tests** (integration, real DuckDB, in `test_submodule_ports.py` or a new
`test_port_defaults.py`)
1. Open + default: the step runs with the value. No 🔌 badge, no blocker.
2. Open, no default: unchanged (existing tests stay green).
3. Connected + default: the connection's value is used and the default is still stored.
4. Identity: default 10, then a connected Parameter `{10}` doesn't re-run;
   `{10, 20}` runs only 20.
5. `wiring_id` / node id unchanged when a default is added, changed or cleared.
6. Two placements, one connected: the other doesn't use the default (one wiring).
7. Dict default: runs, groups, no `TypeError`.
8. Illegal: setting a default on a port that feeds a variable is refused.
9. Nested precedence: every row of §5.
10. Defaulted port-fed argument doesn't appear as a step value.
11. Duplicate, export/import and library snapshot keep the default.
12. Undo restores the previous default.
13. Python code export contains the literal.
Frontend: the `node --test` unit for the handle label (default / overridden /
open).

## 9. Decisions (all recommendations accepted by the user, 2026-12-05)

Also decided: defaults are set by hand only, from the input node's sidebar
panel and its suggestions (§2a), never by a run.

- **D1 — Kinds in v1.** Literal values only (recommended), or Parameter
  references too?
- **D2 — Per-placement value.** (a) v1 has no per-placement override: the
  default is the submodule's, and Duplicate covers divergence (recommended,
  matching one wiring). (b) A defaulted, unconnected port is a ⚙ tunable per
  placement via `binding.params`.
- **D3 — Seeding.** Pre-fill from a shared signature default when a port is
  created (recommended)? Also seed from a single-valued Parameter source on
  extract?
- **D4 — Nested precedence.** Outermost default wins (recommended), as in §5?
- **D5 — MATLAB integer spelling.** Emit to round-trip, or accept and document?

## Staging sketch (after decisions)

1. Storage + `set_port_default` + reader + legality rule + tests 8, 12.
   **Implemented 2026-12-05, tests pass.** `ports.PORT_DEFAULT_KEY`,
   `port_default` / `with_port_default` (stored shape), `port_targets` (shares
   `_Topology.port_targets` with `open_inputs`), `default_target_reason`;
   `edge_view.port_targets`; `scope_service.set_port_default`; handler
   `POST /api/ports/default` (undoable); `tests/test_port_defaults.py`.
2. `Wiring.defaulted_inputs`, narrowed `open_inputs`, `runnable_routes` + tests 1-3, 6, 9, 10.
   **Implemented 2026-12-05.** `runnable_routes` needed no change (an input node is already a route start). The disconnected checks also had to count a defaulted argument as fed (`EdgeView.port_fed_arguments`): removing the Parameter's outer line severs its connection.
3. Value injection at the binding-to-constant point + identity tests 4, 5, 7.
   **Implemented 2026-12-05** in `derive_target_for_node` (every run and export path derives targets there).
4. Frontend: input-node sidebar panel with suggestions (§2a), handle label,
   badges + tests 14-17.
   **Implemented 2026-12-05.** Bundle rebuilt.
5. Code export, MATLAB, import/export/library + tests 11, 13.
   **Implemented 2026-12-05.** Nothing to change: the config blob travels with snapshots, and exports derive targets. MATLAB integer spelling documented as a known gap (D5).
6. Update `docs/claude/submodule-ports.md` (Owners table, Behaviour, Identity).
   **Done 2026-12-05.**

## Follow-up: D5 implemented (2026-12-06)

User asked to extend scidb's `declared_spelling` to port defaults. New
database-only `for_each` option `declared_values` (`scifor.FOR_EACH_OPTIONS`),
applied in `_for_each_prepare` and the MATLAB bridge; MATLAB gets it as literal
text. See docs/claude/defaults-and-port-defaults.md, "The declared spelling".

