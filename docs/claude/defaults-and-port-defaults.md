# Four kinds of "default": signature, step value, library Parameter, port

*Written 2026-12-05 while planning port defaults
(`.claude/plan-submodule-port-defaults.md`). Read this before touching any
value that applies "when nothing is connected", a placement's `binding.params`,
or a submodule input node's settings. Companion to
[submodule-ports.md](submodule-ports.md).*

## Why this note exists

"Default" means four different things in SciStack. Each has its own owner,
applies to different arguments, and treats identity differently. Mixing them up
is the NOTE 4 failure mode: two owners for one value, and readers that disagree.

| | Signature default | Step value (⚙) | Library Parameter default | Port default |
|---|---|---|---|---|
| **What** | `def f(x, gain=2)`, the function's own | An unwired argument that has a signature default, set per placement | The value a library ships for a project Parameter it needs | The value a submodule input port feeds when nothing is connected to it |
| **Owner** | `scifor.signature.function_arguments` | `library_service.unwired_step_values`. Value in the placement's `binding.params["fn.arg"]` | `read_library(...).parameter_defaults`, written by `declare_requirements` on placement | The input node (`inputPortNode`) on the submodule's canvas. Writer `set_port_default` |
| **Applies to** | An argument nothing feeds | Same argument, once a placement sets a value | A project Parameter (then fed by a Parameter node like any other) | An argument fed by the port, while no placement connects the port |
| **Scope** | The function | One placement | The project (declared once, project value wins afterwards, D1) | The submodule definition, shared by every placement |
| **Recorded as a constant?** | **No.** Python fills it in and provenance never sees it | Yes, once set (a new variant even at the same value) | Yes, as any Parameter value | **Yes, always** |

## The rules that keep them apart

1. **A port-fed argument is never a step value.** The inner `port -> fn` edge is
   drawn, so `unwired_step_values` treats the argument as fed. ⚙ never lists it.
2. **`binding.params` can't set a port-fed argument**
   (`execution_service._refuse_params_on_ports`). A port default doesn't change
   that: the port is the one owner of that argument's value.
3. **A signature default is a seed, not a link.** When a port is created and
   every argument it feeds shares one signature default, the port default is
   pre-filled with it. After that it's explicit. Editing the function doesn't
   move it.
4. **A library Parameter default is about Parameters, not ports.** If a library
   wants a recipient to supply a value by name, that's a Parameter. If it wants
   the submodule to work as soon as it's placed, that's a port default.

## Port defaults: resolution

Per (inner node, argument) an input port feeds:

1. **A connection reaches the port** on any placement: the connection wins. The
   default stays stored and is shown as overridden.
2. **No connection, the port has a default:** the default is fed as a constant.
3. **No connection, no default:** open port, as before (🔌 badge, the step
   can't run, the skip report names the port).

Owner: `ports.resolve_wiring`. It reports case 2 in `Wiring.defaulted_inputs`,
and `Wiring.open_inputs` holds only case 3. Every "is this port open?" reader
(`_wiring_blocker`, badges, skip report, `hidden_wirings`, `runnable_routes`)
reads `open_inputs`, so none of them need to know about defaults.

**One wiring per submodule applies.** A port's connections are the union of all
its placements'. If one placement connects the port, every placement gets that
connection, and the default applies only when **no** placement connects it. For
different values per placement, use ⎘ Duplicate (user decision 2026-12-05, D2).

**Nested:** walking inward from the outermost open port, the first default met
wins (D4). Outer open with no default falls through to an inner port's default.

**Legal only onto function arguments.** A port that feeds a variable node can't
hold a literal default. The setter refuses, and the resolver ignores a default
made illegal by a later inner edit, with a WARN.

**A single value.** A default is one value, possibly a list or dict. It is never
an `EachOf`. For variants, connect a Parameter.

## Port defaults: identity

- A port never reaches identity, and its default doesn't either. The default is
  recorded as a constant under the **inner function's argument name**, which is
  exactly how a Parameter-fed value is recorded. `parameter_names` is recorded
  but never identity (`scidb/run/foreach_call.py`). So:
  - default `10`, then connecting a Parameter `{10}`: same identity, nothing re-runs;
  - Parameter `{10, 20}`: only 20 runs.
- `wiring_id` hashes variable inputs, outputs and PathInputs, not constants. So
  adding, changing or clearing a default never moves a node id, a saved position
  or an `_intent` statement.
- A default **is** part of the submodule definition: it changes
  `canvas_snapshot.signature` and a library's `definition_hash`.
- Changing a default is a new computation for every placement that uses it. Old
  records stay as an older variant (no migration in beta).
- A port default equal to the function's signature default is still a different
  variant from leaving the argument unwired. Signature defaults aren't recorded
  and port defaults are. This is the same accepted behaviour as step values.
- Dict and list defaults go through `constants_identity_key`
  ([constants-are-not-scalars.md](constants-are-not-scalars.md)).

## How a default gets set

**Only by a person, never by a run** (user decision 2026-12-05). A run that
wrote one would change the definition as a side effect, depend on run order, and
hide a genuinely open port's 🔌 badge.

Clicking an input node opens its sidebar panel. Output nodes still have none
(`nodeSelection.SIDEBAR_NODE_TYPES`). The panel shows:

- **Default:** an editor and Clear, the only writer;
- **Now feeding:** connection, default or open, from `Wiring`;
- **Suggestions**, each with "Use as default": values connected now, values used
  before (from scidb's `provenance.query.function_variant_configs`, per target
  argument, with record counts; this includes runs from before the extract,
  because ports never reached identity), and the function's signature default.

## Implementation (2026-12-05)

| Piece | Where |
|---|---|
| Stored shape `{"portDefault": {"value": x}}` in the input node's `_node_config` | `ports.PORT_DEFAULT_KEY`, read by `ports.port_default`, written by `ports.with_port_default` |
| Writer (undoable, refuses a non-argument target) | `scope_service.set_port_default`, `POST /api/ports/default` |
| Loader of every input node's default | `edge_view.load_port_defaults` (raw blob read, `pipeline_store.get_saved_configs`) |
| Resolution | `ports.resolve_wiring(port_defaults=...)` → `Wiring.defaulted_inputs: {(node, arg): PortDefault}` |
| "Is this argument fed by a port?" (disconnected checks) | `EdgeView.port_fed_arguments` (open + defaulted) for the canvas colour and `_wiring_blocker`; the skip report counts only defaulted ones (it asks "can it run?") |
| Run value | `execution_service.derive_target_for_node`: a defaulted argument is a constant. Recorded rows are kept only if they ran with the default (`_with_port_defaults`), else the target is built from edges. Node Run, pipeline compile, Python and MATLAB export and custom plots all derive targets here |
| Badges and labels | `scope_service.build_pipeline_nodes` (`port_defaults`, `defaults_in_use`; a defaulted port is never in `open_ports`), `graph_service._annotate_port_defaults` (`port_default`, `default_in_use` on the input node) |
| Sidebar panel | `scope_service.port_default_info`, `GET /api/ports/{node_id}/default`; `PortSettingsPanel.tsx`; wording in `portDefaults.ts` |

Logs: `[ports] resolve_wiring: port <name> on <sub> -> <node>.<arg> uses its
default <repr>` (INFO), `[ports] port <name>: default ignored, …` (WARN),
`[scope_service] set_port_default <sub>.<name>: <old> -> <new>` (INFO),
`[execution] node … argument(s) fed by a port default: …` and `… N of M
recorded row(s) ran with the port default(s)` (INFO), `[ports]
port_default_info …` (DEBUG), and `[edge_view] ports: … N defaulted`.

Tests: `scistack-gui/tests/test_port_defaults.py` (stored shape, legality,
nested precedence, end to end on the seeded run: nothing re-runs at the
recorded value, a new value is a new variant, a connection wins, reports,
exports, the panel's suggestions), `frontend/src/components/DAG/portDefaults.test.ts`.

## The declared spelling (D5, user decision 2026-12-06)

MATLAB has no integers, so a port default of `6` reaches `for_each` as
`6.0`. Recorded as passed, a MATLAB run would be a different variant from a
Python run of the same default (`constants_identity_key` is repr-based). The
default is a declaration, so the owner of declared spellings handles it:
`scidb.project.entities.declared_spelling(inputs, parameter_names,
declared_values=...)` (see [declared-parameter-spelling.md](declared-parameter-spelling.md)).

- **The option:** `declared_values` (`{argument: value}`), a database-only
  `for_each` context option declared once in `scifor.FOR_EACH_OPTIONS`.
  Never identity itself. `_for_each_prepare` applies it with the Parameter
  names.
- **The GUI states it:** `derive_target_for_node` stamps each target with
  `declared_values` (its port defaults). The Python runs pass it (a no-op on
  an int, so both paths state the same fact). The MATLAB generator emits
  `'declared_values', struct('low_hz', '6')`: the value's `repr` as **text**,
  because a value would cross MATLAB as a double and lose the very spelling
  it states (`matlab_command_format._format_declared_values_pair`).
- **MATLAB carries it:** `+scidb/for_each.m` (`declared_values_to_python`),
  `Pipeline.m` (deferred steps), the bridge's `for_each_prepare` (before the
  skip hook, as for Parameter names) and `pipeline_register_step`, which
  parse it with `scidb.project.entities.declared_values_from_text`. MATLAB
  `scifor.for_each` discards it, as every database-only option.
- **Precedence:** an argument is fed by a Parameter or a port, never both;
  were it both, the declared Parameter wins.

Tests: `scidb/tests/test_declared_spelling.py` (`TestDeclaredValues`,
`TestDeclaredValuesFromText`, `TestRunRecordsTheDeclaredDefault`),
`scimatlab/tests/test_bridge_declared_values.py`,
`scistack-gui/tests/test_port_defaults.py::TestDeclaredValues`. The MATLAB
side needs the MATLAB suite (`TestSciforForEachParity.m` lists the option).

## Known gaps

- **No per-placement value (D2).** A defaulted port isn't a ⚙ tunable. Use ⎘
  Duplicate for a placement that needs another value.

## Where to look

| Question | Owner |
|---|---|
| Does this argument have a signature default? | `scifor.signature.function_arguments` |
| Which arguments are ⚙ step values? | `library_service.unwired_step_values` |
| What does a placement override? | `use.binding.params`, applied by `scidb.run.pipeline.PipelineBinding` |
| What does a port feed, and is it connected, defaulted or open? | `ports.resolve_wiring` → `Wiring` |
| What is a port's default? | The input node's saved config, read through `ports` |
| Is a port-fed argument also set by a binding? | `execution_service._refuse_params_on_ports` |
