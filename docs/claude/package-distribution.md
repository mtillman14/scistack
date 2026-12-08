# Package Distribution: Versioning, Dependencies & the Dev-Install Contract

How the packages in this monorepo are versioned, released, wired together in
development, and what that machinery hides. Rewritten 2026-09-13 — the previous
version of this file documented package names and a tagging scheme that no
longer exist (`canonicalhash`, `thunk`, `pipelinedb`, `scirun`, `scidb-matlab`,
and per-package `<package>-v<version>` tags). If you find those names in a stale
`.venv`, that is where they came from.

## Directory → distribution → import name

| Directory | PyPI distribution | Import name | Published? |
|---|---|---|---|
| `scistacklog/` | `scistacklog` | `scistacklog` | yes |
| `scicanonicalhash/` | `scicanonicalhash` | `scicanonicalhash` | yes |
| `sciduckdb/` | `sciduckdb` | `sciduckdb` | yes |
| `scifor/` | `scifor` | `scifor` | yes |
| `scistackplot/` | `scistackplot` | `scistackplot` | yes |
| `scidb/` | **`scistack-db`** | **`scidb`** | yes |
| `scimatlab/` | `scimatlab` | `scimatlab` | yes |
| `scistackplotdb/` | `scistackplotdb` | `scistackplotdb` | yes |
| `scistackstats/` | `scistackstats` | `scistackstats` | yes |
| `scistackstatsdb/` | `scistackstatsdb` | `scistackstatsdb` | yes |
| `scistack/` | `scistack` | `scistack` | yes |
| `scistack-gui/` | `scistack-gui` | `scistack_gui` | **not yet** — see "Publishing the GUI" below |

Two names to keep straight: the directory `scidb/` builds the distribution
`scistack-db`, which installs the import package `scidb`. So `pip install
scistack-db` but `import scidb`, and in a `dependencies` list you write
`scistack-db`. Everything else is import-name == distribution-name, except
`scistack-gui/` → `scistack_gui`.

## Layering

```
Layer 0   scistacklog, scicanonicalhash, sciduckdb
Layer 0.5 scifor        (→ scistacklog)
          scistackplot  (→ scistacklog)          in-memory plotting, no DB
          scistackstats (→ scistackplot)
Layer 1   scistack-db   (→ scicanonicalhash, sciduckdb, scifor, scistacklog)
Layer 2   scistackplotdb (→ scistackplot, scistack-db)
          scistackstatsdb (→ scistackstats, scistack-db)
          scimatlab     (→ scistack-db)
Layer 3   scistack-gui  (→ everything)
Layer 4   scistack      (→ scistack-gui; the one-stop `pip install`)
```

The plotting split matters: `scistackplot` is deliberately database-free — it
takes a long-format DataFrame and a `PlotSpec` and knows nothing about scidb.
`scistackplotdb` is the adapter that loads scidb variables into that long table.
Anything that needs a database to make a plot belongs in `scistackplotdb`;
anything about plot semantics belongs in `scistackplot`. (This is CLAUDE.md
NOTE 3 applied to the plotting stack, and it is why `scistack-gui`'s
`plot_service.py` is explicitly only an adapter.)

## Versioning: lockstep, derived from git tags

Every package uses `hatchling` + `hatch-vcs`, all with the same stanza:

```toml
[tool.hatch.version]
source = "vcs"
raw-options = { search_parent_directories = true, local_scheme = "no-local-version" }
```

`search_parent_directories = true` is the load-bearing part: each package walks
up to the **repo root** `.git`, so all 14 read the *same* tag. There is no
version string anywhere in the repo to edit, and no package can have a version
of its own. One tag, one version, everything.

`.github/workflows/publish.yml` fires on `v*`, runs the full CI suite as a gate,
builds all 12 shipped packages into one `dist/`, and publishes via PyPI trusted
publishing (OIDC, no secrets — each project must list the workflow as a trusted
publisher). A guard step greps the built filenames for `.dev`, `aN`/`bN`/`rcN`,
or `+local` segments and refuses to publish if any appear, because hatch-vcs
emits those whenever HEAD is not exactly on the tag or the tree is dirty.

Consequence worth internalising: **a release is all-or-nothing and version
numbers carry no per-package meaning.** `scistackplot 0.1.27` and
`sciduckdb 0.1.27` say only "same commit", not "changed together".

### Sibling pins follow the tag

A sibling dependency is listed **unversioned** in `[project] dependencies`.
At build time the `hatch-dependency-coversion` metadata hook (pinned in
`[build-system] requires`) rewrites each one to `==<this build's version>`, so
the `v0.1.33` wheel of `scimatlab` requires `scistack-db==0.1.33`. Only
same-version sets are ever tested together, so exact pins are the honest
statement. Three things make it work, all per `pyproject.toml`:

- `dynamic = ["version", "dependency-coversioning"]`: the extra entry is
  arbitrary but needed, or hatchling never calls the hook.
- `[tool.hatch.metadata.hooks.dependency-coversion] override-versions-of` must
  list every sibling **exactly as spelled** in `dependencies` (raw string match).
  A sibling left off ships unversioned.
- `.github/scripts/check_lockstep_pins.py` runs after every build (the CI build
  job and `publish.yml`). It treats the wheels in the output folder as the
  internal set and fails unless each sibling dependency is `==` the version.
  That makes the build loop the only owner of the list of packages.

In a checkout the version is a `.devN` one, so the pins name versions that
are on no index: `pip install -e <pkg>` without `--no-deps` cannot resolve its
siblings. Use `dev-install.sh`.

## The dev-install contract, and what it hides

`dev-install.sh` installs everything editable in layer order, every line with
`--no-deps`:

```bash
pip install -e $SCRIPT_DIR/scistacklog --no-deps
...
```

`--no-deps` is there for one good reason: without it, pip would happily fetch a
sibling from PyPI and shadow your editable checkout. With it, the local tree
always wins.

**The cost — and this is the thing to remember — is that `dev-install.sh` never
resolves a dependency graph.** No third-party requirement is installed by it, no
internal floor is ever checked, and no `dependencies` list in any
`pyproject.toml` is ever read. The declarations are inert text in development.

`ci.yml` papers over the third-party half with a hand-maintained line:

```bash
pip install pandas numpy duckdb
pip install pytest pytest-cov matplotlib seaborn plotly tomli-w
```

with a comment instructing you to keep it in sync with the `dependencies`
blocks. Nothing enforces that sync.

So the environment in which all of this is developed and tested — one flat venv
with every package editable and every third-party dep pre-installed — is the one
environment in which broken metadata is undetectable. A defect only surfaces for
someone doing a real `pip install` of one package.

### Accidental-satisfaction traps this creates

- **Transitive third-party deps.** A package that imports `pandas` at module
  level without declaring it gets it via `scistack-db`. Correct until the day
  `scistack-db` drops pandas.
- **A test-only dependency propping up a runtime import.** Six modules do a hard
  `tomllib` → `tomli` fallback (`scifor/project/discovery.py:37`, `scidb/project/discover.py:52`,
  `scidb/project/entities.py:90`,
  `scistack/uv_wrapper.py:48`, `scistack_gui/project/config.py:33`). `tomllib` is 3.11+,
  CI's floor is 3.10, and no package declares `tomli` at runtime. CI passes
  because `pytest-cov` → `coverage` → `tomli; python_full_version<="3.11.0a6"`.
  A user's non-test 3.10 install gets `ModuleNotFoundError` from `import scifor`.
  Only `scidb/inspect/cli.py:51` degrades gracefully.
- **Internal floors nobody resolves** (fixed: siblings are now pinned `==` the build version, see *Sibling pins follow the tag*). The old `>=0.1.0` floors let pip pair a new `scistackplotdb` with a pre-`v0.1.23` `scidb`.

**Rule of thumb:** a package's `dependencies` must name everything it imports at
module level, including things a sibling happens to supply. Metadata states
intent; transitive availability is a coincidence, not a contract.

**Enforced in CI (2026-10-14):** the build job `pip install`s `scistack`
from the fresh wheels into an EMPTY venv and imports every module of
every SciStack package (`.github/scripts/smoke_install.py`). A
`ModuleNotFoundError` naming a sibling fails the build; a missing third-party
module is a warning (optional extras are absent there). It exists because
`scistack-db` imported a sibling undeclared and v0.1.32 shipped a GUI that
failed at startup for every fresh install.

## Python version floor

The floor is **3.11** (since 2026-12-08), set by DuckDB: sciduckdb requires
`duckdb>=2.0` (storage version 69, and 2.0-only SQL such as an aggregate in a
recursive CTE's `USING KEY`), and DuckDB 2.x declares `requires_python>=3.11`.
On 3.10, pip silently resolves DuckDB 1.5.6. CI's 3.10 leg did exactly that,
because `dev-install.sh` is `--no-deps` and CI installed a bare `duckdb`, and
it failed with hundreds of `ParserException`s. Now CI installs
`"duckdb>=2.0"`, the matrix is 3.11/3.12/3.13, and
`sciduckdb.connection._check_duckdb_version` raises one `ImportError` at
import on DuckDB < 2. The `tomli ; python_version < '3.11'` markers and the
`tomllib`/`tomli` fallbacks are now inert; they were left in place.

The history below explains the older 3.10 floor:

The earlier floor was **3.10**, for a reason unrelated to policy: many modules use
PEP 604 unions (`str | None`) in `def` signatures without
`from __future__ import annotations`, and those annotations evaluate at
definition time. `scifor/pathinput.py:55`, `scidb/store/database.py:163`
and roughly a dozen others raise on 3.9 at import.

Everything except the `requires-python` field already agrees on 3.10:
`ruff.target-version = "py310"`, `mypy.python_version = "3.10"`, the trove
classifiers, the CI matrix (`3.10 / 3.12 / 3.13`),
`docs/getting-started/installation.md:20`, and `scistackplot` /
`scistackplotdb`'s own `requires-python = ">=3.10"`. Only the other 11 packages'
`requires-python = ">=3.9"` disagrees, and it is simply wrong.

## Optional dependencies: which are real

`scistackplot` is the model to copy. `render/__init__.py` exposes
`render_matplotlib` and `render_plotly` as thin wrappers that import
`.mpl` / `.plotly_` **inside the function body**, so `import scistackplot` costs
nothing and the `mpl` / `interactive` extras are honest:

```python
def render_matplotlib(resolved):
    from .mpl import render        # matplotlib only touched here
    return render(resolved)
```

Note that `mpl` includes `seaborn` even though the renderer itself does not use
it — `codegen.py:95` *emits* `import seaborn as sns` into generated `plot_`
endpoint source, so seaborn must be present wherever that generated code later
runs. That is a property of the generated artifact, not of the renderer.

`scidb` → `pyarrow` (`database.py:1381`) is genuinely optional and correctly
guarded with `except ImportError: pass`, falling through to a slower path.
`scifor` → `pandas`/`numpy` are all function-local or under `TYPE_CHECKING`.

The counter-example is `scistack_gui/services/plot_service.py`, which guards the
plotting imports with `_require_scistackplot()` and a "pip install scistackplot
scistackplotdb" hint — presenting them as optional while declaring no extra that
would install them, and while `plot_service.py:869` imports `matplotlib`
unguarded anyway. Reading the guard, note that bare `scistackplot` is not
enough: the save/export path calls `render_matplotlib`, so the GUI needs
`scistackplot[mpl]`.

## Publishing the GUI

`scistack-gui` was once excluded from `publish.yml`, with this comment:

> scistack-gui is intentionally excluded — it needs a JS frontend build before it
> can ship a correct wheel.

That is only half true, and the distinction matters. The built standalone bundle
**is committed**: `scistack_gui/static/index.html` plus
`static/assets/index-*.css|js` are tracked in git (only `frontend/dist/` is
ignored, and that is a different output path). A wheel built today would contain
a working UI. The real risk is not a *missing* bundle but a **stale** one —
`dev-install.sh` never runs vite, so a committed `.tsx` change is inert until
someone rebuilds, and publishing would ship whatever was last committed.

Two vite targets, only one of which is a packaging concern
(`frontend/vite.config.ts`):

| `VITE_BUILD_TARGET` | Output | Consumed by |
|---|---|---|
| `standalone` (default) | `../scistack_gui/static/` | FastAPI, and therefore the wheel |
| `webview` | `../extension/dist/webview/` | the VS Code `.vsix` via `vsce package` |

Only `standalone` reaches PyPI. The webview target is a single un-split bundle
because VS Code webviews can only load nonce-bearing scripts from the extension
directory — it ships through `vsce`, never through a wheel.

**Why the GUI needs to be on PyPI at all:** the VS Code extension spawns
`python -m scistack_gui.server` against the user's selected interpreter
(`extension/src/pythonProcess.ts:5`) and reports a diagnostic when "this
interpreter has no scistack_gui" (`pythonProcess.ts:103`).
`extension/README.md:11` already tells users their interpreter "must have
`scistack-gui` installed" — but today the only way to satisfy that is to clone
the monorepo and run `dev-install.sh`. Until the package is published, the
extension cannot be shipped to anyone outside this repo.

The planned end state (see `.claude/dependency-metadata-audit-plan.md` Stage 6)
is that `scistack-gui` is published and `scistack` depends on it, making
`pip install scistack` the single command that installs everything. That
direction is load-bearing: the GUI must **not** depend on `scistack`, or the
graph gains a `scistack → scistack-gui → scistack` cycle. The one place the GUI
reaches upward today — `startup.py:134`, importing `scistack.uv_wrapper` for a uv
lockfile staleness check — was removed with uv itself on 2026-10-08.

## What CI actually covers

`.github/scripts/test-shards.sh` is the one owner of which packages CI tests
and how they are sharded (`SHARD_GROUPS`, `EXCLUDED`); `ci.yml` builds its test
matrix from it, and `test-shards.sh check` fails when a `tests/` folder is
unaccounted for. `scimatlab` is excluded (it needs a MATLAB licence).

Each package gets its own `pytest` invocation. That is required, not stylistic:
several packages have a top-level `conftest.py` and `from conftest import ...`
in their tests, so spanning two `tests/` directories in one invocation collides
on collection.

## Where to look

- `dev-install.sh` — layer order, and the `--no-deps` decision
- `.github/workflows/publish.yml` — lockstep release, the non-clean-version guard
- `.github/workflows/ci.yml` — the hand-maintained third-party install list
- `docs/claude/archive/layer-friction-analysis.md` — which layer owns which concern
- `.claude/dependency-metadata-audit-plan.md` — the outstanding repair plan for
  the drift described above
