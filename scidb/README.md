# SciDB

Database operations layer for SciStack. Provides abstractions for defining typed variables, configuring the database, and saving/loading data by metadata.

## Named Filters (value-based, reusable)

`Filter` objects are first-class values — assign them to a variable and reuse
them in any `where=` clause, or compose them with `&` / `|` / `~`:

```python
# Define once (this IS a ColumnFilter — no special wrapper needed)
clean_gr = GAITRiteLoadedCycle["StepLengths_GR"] != 0

# Use anywhere
for_each(mean_change_from_reference,
         inputs={"baseline": Fixed(GAITRiteLoadedCycle["StepLengths_GR"], session="BL"),
                 "value":    GAITRiteLoadedCycle["StepLengths_GR"]},
         outputs=[DeltaStepLength],
         where=clean_gr & (UAStartFoot() == "A"))

# Compose named filters
clean_and_unilateral = clean_gr & (UAStartFoot() == "U")
for_each(..., where=clean_and_unilateral)
```

MATLAB equivalent:

```matlab
clean_gr = GAITRiteLoadedCycle("StepLengths_GR") ~= 0;
scidb.for_each(@meanChangeFromReference, ..., where=clean_gr & (UAStartFoot() == "A"));
```

## Permanent Schema-Level Exclusions

For data that should be excluded from **every** analysis (e.g., a failed
recording session), use the exclusion registry instead of per-call filters.

```python
# Mark a specific trial as excluded (persisted in the database)
scidb.exclude_schema(subject=1, trial=2,
                     reason="equipment malfunction during recording")

# Exclude an entire subject (trial omitted = wildcard)
scidb.exclude_schema(subject=3, reason="participant withdrew")

# Inspect currently-excluded combinations
exclusions_df = scidb.list_exclusions()

# Re-include (logged; the original exclusion row is preserved)
scidb.include_schema(subject=1, trial=2,
                     reason="re-reviewed video, recording was valid")
```

MATLAB equivalent:

```matlab
scidb.exclude_schema("equipment malfunction", 'subject', 1, 'trial', 2)
scidb.include_schema("re-reviewed, recording was valid", 'subject', 1, 'trial', 2)
tbl = scidb.list_exclusions()
```

**Scoped to one variable** (`variable=`): that variable is bad or absent
here, and so is everything computed from it, however many steps down. Those
steps skip the location and their outputs read ⊘ "inherited from <variable>".
Including a later variable again (`include_schema(..., variable=Filtered)`)
stops it there. A step that averages over trials leaves the excluded ones out,
and its saved result reads out of date until it is run again. Two presets
write the same rows:

```python
scidb.exclude_schema("EMG lead fell off", variable=RawEMG, subject=3, trial=2)
scidb.mark_missing_expected(RawEMG, subject=4)      # scoped exclusion
scidb.mark_present_expected(RawEMG, subject=4)      # scoped include
```

Exclusions live in the `__scidb_schema_overrides` table (one row per change,
with its reason) and are applied automatically by `for_each` before the
iteration loop: an excluded location is not run. They are not part of any
record or invocation identity.

```python
from scidb import configure_database, BaseVariable
import numpy as np

db = configure_database("experiment.duckdb", ["subject", "session"])

class RawSignal(BaseVariable):
    schema_version = 1

RawSignal.save(np.array([1, 2, 3]), subject=1, session="A")
raw = RawSignal.load(subject=1, session="A")  # one match -> a BaseVariable; several -> a list
all_versions = list(RawSignal.load(subject=1, session="A", version="all"))
```

## Did that step work? (step verdict)

```python
from scidb.provenance.status import step_status

v = step_status(db, filter_emg, [FilteredEMG])
v.status_line()   # "✅ Succeeded · 40 of 40 up to date · ＋4 new to process"
v.chip()          # the top reason: "✕ 3 failed", "↓ 2 missing input", "○ not run", ...
```

Every planned location (the product of each iteration key's levels, taken
within each stratum of the declared between keys) gets one state: ✓ present,
⚠ warning (an anomaly finding the run stored), ↻ outdated, ✕ failed, ↓ missing
input, ＋ new, ○ not run, ⊘ excluded. `scidb status FN` prints the same.
Try a function without saving anything: `scidb.run.try_step.try_step(fn,
inputs, outputs, locations=...)`. Details: `docs/claude/pipeline-status.md`.

## Data Inventory (missing schema-key combinations)

"Which combinations of these schema keys have no data?" The inventory crosses
every value each chosen key has anywhere in `_schema` (in the declared
`[schema_keys]` order) and gives each combination a status: `present`,
`missing`, or `excluded` (an active `exclude_schema` matches it; excluded wins
over present). A deeper row counts for its projection onto the chosen keys,
and only the database is consulted, never a Variable.

```python
from scidb.provenance.inventory import schema_inventory, write_inventory_csv

inv = schema_inventory(db, ["subject", "session"])   # None = every key
inv.counts            # {"present": 10, "missing": 2, "excluded": 0}
write_inventory_csv(inv, "missing.csv", missing_only=True)
```

```bash
scidb inventory --keys subject,session          # counts + missing table
scidb inventory --all --csv inventory.csv       # every combination + status
scidb inventory --within group                  # one inventory per study arm
```

`within=["group"]` (CLI `--within group`) runs the inventory separately for
each `group` value and crosses only the values found in that arm, so a subject
of one arm is never reported missing at the other arm's sessions. Use it for
design keys (arm, site, protocol).

Above 1,000,000 combinations the call raises before building the product. The
GUI's 📋 Inventory button shows the same table. Details:
`docs/claude/data-inventory.md`.

## Append-only tables (TableDecl.log)

The database is append-only (`.claude/plan-duckdb-owned-state.md` D1). A
fixed table whose rows change is declared append-only in
`scidb.store.tables`; it is then created as a log `<name>__log` plus a view
`<name>` of the current rows (shape and writers: sciduckdb README, "Append-only
log tables"). Readers keep querying `<name>`; writers use only
`append_log.append` / `append_log.remove`.

```python
from sciduckdb import append_log
from scidb.store import tables

POSITIONS = tables.declare(tables.TableDecl.log_table(
    "_pipeline_node_positions", owner="scistack_gui",
    columns={"pipeline_id": "VARCHAR", "node_id": "VARCHAR", "x": "DOUBLE", "y": "DOUBLE"},
    keys=("pipeline_id", "node_id"),          # THE owner of the key columns
    statements=(),                            # extra statements, run after the log DDL
))
tables.ensure(duck, POSITIONS.name)
append_log.append(duck, POSITIONS.log, [{"pipeline_id": "p", "node_id": "7", "x": 1.0, "y": 2.0}])
```

`decl.append_only` says whether a declaration is one. On open (`ensure` /
`ensure_core`, read-only connections included) a declared append-only table
that exists as a plain table is refused with `sciduckdb.OldTableShapeError`:
"This project file was created by an older SciStack (table X has the old
shape). Create a new project." Checked once per connection and table.

Converted so far (WP A5, scidb's bookkeeping): `_record_exclusion` (the
excluded flag, moved off the now write-once `_record`; owner
`scidb.store.record_exclusion`, whose `excluded_sql(alias)` is the one SQL
spelling every reader uses), `_variant_pin` (a release appends the pin's row
again), `_schema_key_order` (keyed by order and position) and
`_schema_key_parent` (stored, not derived: the parents are declared).
`VersionedStore` (saved plots, presets, saved stats) is three pieces plus a
view under the store's table name: `<table>_version` (write-once, `version_id`
from `_append_seq`; the version number is `row_number()` on read),
`<table>_envelope` (log keyed by `version_id`; a key rename appends a
revision) and `<table>_label` (log keyed by item: scope, name, hidden).

## Logging

Every scidb operation logs through the shared [`scistacklog`](../scistacklog/README.md) facade. `configure_database()` points both log files beside the database file and writes a run-context header (package versions, Python version, pid), so each log file is self-describing:

- **journal** (`scistack.log`): for the scientist. One block per run: what ran, the counts, how long, and each failure labelled with who can fix it.
- **debug file** (`scistack-debug.log`): for whoever debugs SciStack. Everything, at DEBUG by default (named internal steps with durations, per-iteration `[run]`/`[skip]` lines, per-phase `[timing]` tables), with the originating layer (`[scidb]`, `[scifor]`, `[matlab]`, …) and the run id on every line.
- **console** (stderr): the pipeline narrative, at INFO.

```python
from scidb import Log

Log.set_level("INFO", sink="file")   # a quieter debug file
Log.set_level("DEBUG")               # both sinks
```

or set the `SCIDB_LOG_LEVEL` environment variable, or pass `-v` to the `scidb` CLI.
