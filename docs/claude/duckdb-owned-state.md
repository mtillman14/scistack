# State DuckDB could own: a DuckDB 2.0 audit

*Implemented since (v0.4.28): how it works now is
[append-only-database.md](append-only-database.md). This page stays as the
audit and the reasoning behind it.*

*Written 2026-12-07 against DuckDB 2.0.1 (the floor is `duckdb>=2.0`, owned by
`sciduckdb/pyproject.toml`). This page is an audit, not a plan: nothing below is
implemented. It answers the question "which rules and state live in Python that
the database itself could own?", in plain language first and with technical
details after each item.*

*Two parts. **Part 1** (items 1-7) is rules and bookkeeping DuckDB could own.
**Part 2** (items G1-G5, added the same day) is narrower and higher-value: the
facts the GUI currently **guesses** about the backend, and the change that
removes each whole bug class. Read Part 2 first if the question is "what
removes the most GUI ↔ backend bugs?"*

*Added later the same day: [Decided: the database is append-only](#decided-the-database-is-append-only),
a design rule from the project owner, and
[Can `ON CONFLICT DO NOTHING` go?](#can-on-conflict-do-nothing-go). The rule
changes items 3, 4 and 5 and G2, G3 and G5; each says how.*

Every feature claim below was **tested on DuckDB 2.0.1** (see
[How the claims were checked](#how-the-claims-were-checked)). Re-check them
when DuckDB moves to 2.1: several limits are listed upstream as "not yet
supported".

---

## The big picture

A SciStack project keeps everything in one `.duckdb` file, and several programs
read it:

```mermaid
flowchart LR
    DB[("project.duckdb")]
    PY["Python (scidb)"] --> DB
    ML["MATLAB"] --> DB
    GUI["VS Code GUI"] --> DB
    DV["DBeaver / any SQL viewer"] --> DB
```

The file holds the **data**, but some **rules about the data** live only in
Python: which result is current, how a location gets its ID number, what else
to delete when a variant is deleted. A rule that lives in Python is invisible
to MATLAB and to a SQL viewer, so they must re-implement it (two owners, which
can drift; CLAUDE.md NOTE 4) or do without it.

**Analogy:** a shared lab freezer and its sample log. A rule that lives in
Python is like a labelling convention only one technician knows. A rule that
lives in the database is like a rule the freezer enforces: everyone gets the
same behaviour.

```mermaid
flowchart TB
    subgraph Today["Today: the rule lives in Python"]
        R1["'Which result is current?' rule"] --> P1[Python]
        M1[MATLAB] -. "can't see the rule" .-> X1[("file")]
        P1 --> X1
    end
    subgraph Goal["Goal: the rule lives in the file"]
        X2[("file<br/>+ rule")] --> P2[Python]
        X2 --> M2[MATLAB]
        X2 --> D2[DBeaver]
    end
```

## What DuckDB 2.0 changed, and the catch

The headline 2.0 feature is **triggers**: automatic rules the database runs
whenever data changes ("when a row is deleted here, also delete the matching
rows there"; "when anything changes, write a logbook line").

**The catch.** Almost every SciStack write is "insert this row unless an
identical one is already there" (`INSERT ... ON CONFLICT DO NOTHING`). That is
what makes re-running a pipeline harmless (content-addressed ids,
`database-model.md` section 0). DuckDB 2.0 executes `ON CONFLICT` as a merge,
and a merge is refused on most tables with triggers. So triggers cannot simply
be switched on: the writes to a table must first be rewritten. (The
append-only rule, [below](#decided-the-database-is-append-only), shrinks this
catch to the variable-data tables.)

| Feature | Plain-language meaning | 2.0.1 |
|---|---|---|
| `CREATE TRIGGER` (`AFTER`, `FOR EACH STATEMENT`, `REFERENCING OLD/NEW TABLE`) | Automatic rules on change | Works. Trigger writes roll back with the transaction. |
| `AFTER INSERT` statement trigger + `ON CONFLICT DO NOTHING` | Logbook on insert, with the "unless already there" save | Works. The `NEW TABLE` holds only the rows actually inserted. |
| Any `UPDATE`/`DELETE` trigger + `ON CONFLICT DO NOTHING` | | **Fails**: `MERGE INTO is not supported on tables with triggers` |
| `INSERT` trigger with `NEW TABLE` + `ON CONFLICT DO UPDATE` / `INSERT OR REPLACE` | "Insert, or update if already there" | **Fails**: `ON CONFLICT DO UPDATE is not yet supported with REFERENCING NEW TABLE AS triggers` |
| `DELETE` trigger + `INSERT ... SELECT ... WHERE NOT EXISTS (...)` | The "unless already there" save, written without `ON CONFLICT` | Works (the escape hatch) |
| `BEFORE ... FOR EACH ROW`, `UPDATE ... FOR EACH ROW` triggers | | Not supported (upstream docs) |
| Deferred `PRIMARY KEY` / `UNIQUE` | Check uniqueness at commit, not per statement | New, but a deferred key cannot be an `ON CONFLICT` target |
| Recursive CTE with `USING KEY` | Walk a whole DAG in one question | Works; faster in 2.0; `UNION` and `UNION ALL` now mean different things |
| Data-modifying CTE | Several writes in one statement | Works |
| Table macros (`CREATE MACRO ... AS TABLE`) | Shared, named queries stored in the file | Works |
| Sequence default + `ON CONFLICT DO NOTHING RETURNING` | One roll of numbered labels | Works (a conflicting row still uses up a number, so gaps appear; harmless) |
| `UNIQUE NULLS NOT DISTINCT` | Treat two blanks as equal | **Parse error** |
| Plain `UNIQUE` with NULLs | | Treats NULLs as distinct (both rows inserted) |
| Unique index on a generated column, or on a `COALESCE` expression | Spell the blank explicitly | Works: catches the duplicate |
| `ON DELETE CASCADE` | Delete a parent, its children go too | **Parse error** |
| `SAVEPOINT` | Undo half of an all-or-nothing batch | **Parse error** |
| Materialized views | Stored summary tables that update themselves | Not in 2.0 (upstream suggests trigger-maintained tables) |
| `AFTER UPDATE` trigger whose body calls `error('...')` | Make the database refuse an edit | Works: the `UPDATE` is refused and rolled back. But the trigger then makes every `ON CONFLICT` insert into that table fail. |
| Plain `INSERT` of an id that already exists, inside a transaction | | Constraint error, **and the whole transaction is aborted** |
| `INSERT ... SELECT` without `DISTINCT`, with the same id twice in one batch | | **Fails** (`ON CONFLICT DO NOTHING` quietly drops in-batch duplicates; the escape hatch does not) |
| `duckdb.extract_statements(sql)[0].type` | Ask DuckDB's own parser what a statement does | Reports `UPDATE` and `DELETE`, but an upsert reads as `INSERT` and a data-modifying CTE as `SELECT` |

---

## Decided: the database is append-only

**The rule (project owner, 2026-12-07).** The database never updates or
deletes a row. There is one exception: deleting **variables' data** in
limited cases. Nowhere in the database is there an `ON CONFLICT DO UPDATE` or
`INSERT OR REPLACE`.

**Follow-up decisions (2026-12-07).** Recorded as D1–D13 in
`.claude/plan-duckdb-owned-state.md`, the implementation plan:
- lineage is kept when data is deleted;
- Clear data deletes only data and adds a "cleared" marker;
- a record whose data is gone is absent everywhere except lineage and history
  views;
- the guard enforces from the start, with no legacy allowances, and also
  checks bulk inserts and refuses dropping tables or columns that hold data;
- schema-key changes are allowed only when they remove nothing (otherwise
  export and import into a new project);
- import always creates a new project, without starter rows, and refuses
  non-empty target tables.

**Plain language.** The database is a lab notebook written in pen. You never
erase an entry. To change a value you write a new, dated entry, and "the
current value" means "the latest entry". The one exception is discarding
samples (a variable's stored data) when they are no longer wanted.

```mermaid
flowchart LR
    subgraph Old["Edit in place (forbidden)"]
        A1["node 7 at (100, 40)"] -->|"you drag it"| A2["node 7 at (180, 60)<br/>old position gone"]
    end
    subgraph New["Append-only"]
        B1["#1: node 7 at (100, 40)"]
        B2["#2: node 7 at (180, 60)"]
        B3["'current position' view:<br/>latest row per node → #2"]
        B1 --> B3
        B2 --> B3
    end
```

**What each forbidden write becomes:**

| Today | Append-only form |
|---|---|
| "Insert, or update if already there" (`ON CONFLICT DO UPDATE`) | Append a new row carrying a sequence number; reads use a "latest row per key" view |
| `UPDATE` a field | The same: append the new value |
| `DELETE` a canvas item, intent, or setting | Append a **tombstone** row ("removed at #N"); the view hides keys whose latest row is a tombstone |
| `DELETE` variables' data | Allowed (the exception), in the modules that own it |

The table's key then gains the sequence number: `PRIMARY KEY (node_id, seq)`
instead of `PRIMARY KEY (node_id)`. A sequence default gives each row its
number (tested; see item 1). "Latest row per key" is a window function or
`QUALIFY` inside a view, the same pattern as item 3.

**Why this matters for triggers.** It removes most of "the catch". Every
trigger + `ON CONFLICT` combination that fails needs either an
`UPDATE`/`DELETE` trigger or an upsert. In an append-only database neither
exists, except on the tables whose rows the exception deletes.
`AFTER INSERT` triggers work with `ON CONFLICT DO NOTHING` (tested: the
trigger sees only the rows actually inserted).

### Today's code against the rule

Counted 2026-12-07 with grep over the source of `scidb`, `sciduckdb` and
`scistack-gui`. Comment lines were excluded but SQL quoted in docstrings was
not, so treat the counts as approximate.

| Write | Statements | Files with the most |
|---|---|---|
| `ON CONFLICT ... DO UPDATE` | 13 in 7 files | `pipeline_store.py` 5, `layout.py` 2, `db_save.py` 2; one each in `intent_store.py`, `history.py`, `step_names.py`, `record_store.py` |
| `INSERT OR REPLACE` | 1 | `stores/history.py` |
| `UPDATE` | about 41 in 16 files | `pipeline_store.py` 16, `versioned_store.py` 4, `db_versions.py` 4 |
| `DELETE FROM` | about 47 in 15 files | `pipeline_store.py` 15, `layout.py` 6, `intent_store.py` 6, `key_orders.py` 5 |

**Now (WP A11, 2026-12-08): zero.** Every row above was converted (WPs
A3–A10, B1, C1, C2). The only forbidden-looking SQL left in non-test
source is the allowed exception: one `DELETE FROM` literal each in
`store/variant_delete.py` and `store/clear_data.py`, both inside
`allow_data_delete`. The CI test
`sciduckdb/tests/test_no_forbidden_sql_in_source.py` keeps it that way.

| Write | Statements now |
|---|---|
| `ON CONFLICT ... DO UPDATE` | 0 |
| `INSERT OR REPLACE` | 0 |
| `UPDATE` | 0 |
| `DELETE FROM` | 2 (the allowed data deletes) |

To re-count by hand:

```bash
grep -rnE --include='*.py' 'DO UPDATE|INSERT OR REPLACE|UPDATE [_A-Za-z"{]|DELETE FROM' scidb/src sciduckdb/src scistack-gui/scistack_gui
```

The upserts on variable `dtype` (`db_save.py`, `record_store.py`) are in
scidb's core save path. The rest are mostly the GUI's canvas stores, which
are also the tables undo cares about (item 4).

### Enforcing the rule

**Built (WPs A2 and A11, 2026-12-08): options 1 and 3, always on.**
- `sciduckdb.append_only` owns the check. `DuckConnection.__init__` and
  `reopen` wrap the raw connection in `GuardedConnection`, so every statement
  that reaches DuckDB is checked: `execute`, every fetch method,
  `_executemany`, the statement `insert_frame` / `bulk_insert` build (D10),
  and cursors of the connection. There is no switch, fixture or environment
  variable, and no warn-only mode (D3).
- Refused, with `AppendOnlyViolation` and an ERROR log line (statement kind,
  truncated SQL, thread, transaction owner, file): `UPDATE`, `DELETE`,
  `TRUNCATE`, `ON CONFLICT DO UPDATE`, `INSERT OR REPLACE`, data-modifying
  CTEs, and `DROP TABLE` / `CREATE OR REPLACE TABLE` /
  `ALTER TABLE ... DROP COLUMN` on a table or column that holds data (D11).
  Dropping an empty table or an all-NULL column passes. Views are not checked.
- The one allowance: `with duck.allow_data_delete(reason, tables):`, per
  thread, `DELETE FROM` on the named variable-data tables only, logged at
  INFO. Used by `store/variant_delete.py` and `store/clear_data.py`.
- `sciduckdb/tests/test_no_forbidden_sql_in_source.py` reads every string
  literal in the non-test source of every package (comments and docstrings
  skipped) and fails on forbidden SQL outside those two sites.
- Tests no longer opt in: the `append_only_guard` fixture,
  `guard_enabled()` and `SCISTACK_APPEND_ONLY_GUARD` are gone.

The options as first weighed:

1. **A guard in sciduckdb (recommended; built).** Every writer,
   MATLAB included, goes through `DuckConnection`, so it is the one owner of
   the check:
   - Refuse a statement whose parsed type (`duckdb.extract_statements`) is
     `UPDATE` or `DELETE`, unless the call runs inside an explicit allowance
     such as `with duck.allow_data_delete("variant delete"):`. Only the
     variable-data deletion modules use that allowance.
   - The parser reports upserts as `INSERT` and data-modifying CTEs as
     `SELECT`, so also refuse SQL text containing `DO UPDATE`, `OR REPLACE`,
     or `UPDATE`/`DELETE` inside a `WITH`.
   - Log every allowed delete: who, which tables, how many rows (NOTE 2).
   - Test that the guard refuses each forbidden form and allows the
     exception.
2. **Refusal triggers (not recommended).** An `AFTER UPDATE`/`AFTER DELETE`
   trigger that calls `error()` does refuse the edit (tested). But any
   `UPDATE`/`DELETE` trigger makes that table's `ON CONFLICT DO NOTHING`
   inserts fail, so this would force the escape-hatch rewrite on every table.
3. **A grep test in CI.** Cheapest, but misses SQL built from pieces.

None of these stops DBeaver or another outside SQL tool, which is acceptable.

## Can `ON CONFLICT DO NOTHING` go?

**Short answer: under the append-only rule it doesn't need to.** It is
already an append-only write: "record this fact unless it is already
recorded". It never changes a row.

**Why it is there.** Ids are computed from content (`provenance/save.py:13`,
`provenance/graph.py:14`), so re-running an identical pipeline reproduces
every id. A plain `INSERT` of an existing id is an error, and in 2.0 that
error aborts the whole save transaction (tested):

```
Constraint Error: Duplicate key "id: a" violates primary key constraint.
TransactionContext Error: Current transaction is aborted (please ROLLBACK)
```

Deleting the clause outright therefore breaks every re-run: data, provenance
and the run record all roll back. What has to be kept is "re-saving the same
thing is a no-op".

**When it must be replaced.** Only on a table that gets an
`UPDATE`/`DELETE` trigger. Under the rule, that means only the tables whose
rows the variable-data exception deletes, and only if a cascade-delete
trigger is wanted there (item 5). For those tables the replacement inserts
only rows that aren't already present:

```sql
INSERT INTO r
SELECT DISTINCT * FROM new_rows v
WHERE NOT EXISTS (SELECT 1 FROM r WHERE r.id = v.id)
```

Measured on 2.0.1 (adding 200k rows, half already present, to a 1M-row
table):

| | Time | Works with a `DELETE` trigger |
|---|---|---|
| `ON CONFLICT DO NOTHING` | 0.15 s | No |
| `WHERE NOT EXISTS` | 0.12 s | Yes |

Caveats:
- **`DISTINCT` is required.** The replacement fails on the same id twice in
  one batch, which `ON CONFLICT` quietly drops. Provenance already removes
  duplicates before inserting (`provenance/save.py:736`); check every other
  call site.
- **Missing values (`NULL`) in a key:** compare with `IS NOT DISTINCT FROM`,
  not `=`, or rows with blanks are inserted twice.
- **One owner:** sciduckdb already has a helper that appends the clause
  (`sciduckdb/src/sciduckdb/connection.py:314–326`). Make it the only way to
  write "insert new rows" on a triggered table, rather than editing many
  hand-written statements.
- **The failure appears late.** Adding a `DELETE` trigger succeeds; inserts
  fail later, at runtime, on whichever code path still uses `ON CONFLICT`.
  Add a test that lists every table with a trigger (`duckdb_triggers()`) and
  fails if any `ON CONFLICT` SQL targets one, and log the trigger list when
  the schema is created.

---

# Part 1: rules and bookkeeping DuckDB could own

### 1. Location ID numbers: one roll of labels, not two guessers

**Plain language.** Each combination of schema keys (subject S01 + session
pre) gets a location ID number. Two separate pieces of Python hand out new
numbers, both by "highest in use + 1". They agree only by convention. An
earlier version of this exact setup caused a real duplicate-ID bug
(`schema-id-allocation.md`).

```mermaid
flowchart LR
    subgraph Today
        A["Save one result"] -->|"highest + 1"| N1["new ID"]
        B["Save a batch"] -->|"highest + 1<br/>(separate code)"| N2["new IDs"]
    end
    subgraph Proposed
        C["Save one result"] --> S["Database's own counter"]
        D["Save a batch"] --> S
    end
```

**The blank-key wrinkle.** A location may leave keys blank ("S01, all
sessions"). Databases treat two blanks as different values, so a plain unique
rule would let a duplicate location in. A hidden column that writes the blank
as an explicit marker fixes it.

**Technical.**
- Today: `scidb/src/scidb/store/sciduck.py:200` (single) and `:269` (batch),
  both `SELECT COALESCE(MAX(schema_id), 0) + 1 FROM _schema`. The sequence
  `_schema_id_seq` (`scidb/src/scidb/store/tables.py:261`) is created but read
  by nothing.
- Proposed: `schema_id INTEGER PRIMARY KEY DEFAULT nextval('_schema_id_seq')`,
  a generated location-key column (each key `COALESCE`d to a sentinel) with a
  unique index, and get-or-create as `INSERT ... ON CONFLICT DO NOTHING
  RETURNING` plus a select-back for the rows that already existed.
- Same pattern elsewhere: `seq` in `scistack-gui/scistack_gui/stores/history.py:445,589`
  and `layout.py:439`, and `versioned_store.py:176` (`MAX(version)+1` per
  item). Under the append-only rule all of them use the one shared sequence,
  and a count-from-1 number such as "version 3" is derived on read with
  `row_number()` (plan: `.claude/plan-duckdb-owned-state.md`, §3.1 and A5).

**Effort:** small. **Payoff:** removes a known kind of bug. **Recommended first.**

### 2. Tracing lineage: ask once, not once per generation

**Plain language.** The pipeline is a DAG; every result records the call that
made it, and every call records its inputs:

```mermaid
flowchart LR
    Raw["RawForce<br/>(S01, pre)"] --> F1(["lowpass_filter<br/>cutoff_hz=10"])
    F1 --> Filt["Filtered"]
    Filt --> F2(["peak_force"])
    F2 --> Peak["PeakForce"]
```

To answer "what settings produced this PeakForce?", SciStack walks up the DAG.
Today Python asks the database one question per generation, like tracing a
family tree by mailing one letter per generation. A recursive query asks once:
"follow the parents all the way up".

**Technical.**
- Today: level-by-level Python loops in `scidb/src/scidb/provenance/query.py`
  at about line 456 (the batched walk that feeds `derived_branch_params`
  reproduction), 1062 and 2475.
- Proposed: `WITH RECURSIVE ... USING KEY (node, min(depth))`. Tested shape:

  ```sql
  WITH RECURSIVE anc(node, depth) USING KEY (node, min(depth)) AS (
      SELECT 'c', 0
      UNION
      SELECT e.parent, anc.depth + 1 FROM anc JOIN edge e ON e.child = anc.node
  ) SELECT * FROM anc;
  ```
- Hard part: the per-edge classification (display selectors, PathInput and
  glue types, `MERGE_TYPE`, `SELECTION_TYPE`, constant namespacing by function
  name) has to become a SQL `CASE`. Build it as a side-by-side oracle test
  against the Python walk before switching.

**Effort:** medium. **Payoff:** faster provenance; a prerequisite for item 3.

### 3. "Which result is current?": a rule MATLAB can share

**Plain language.** Re-runs leave several results at one location. SciStack
picks the current one:

```mermaid
flowchart TD
    A["All PeakForce results at (S01, pre)"] --> B{"Same settings?"}
    B -->|"different cutoff_hz"| V["Separate variants:<br/>both kept"]
    B -->|"same settings"| N["Newest one wins"]
    N --> H{"Corrected by hand<br/>later?"}
    H -->|yes| HC["Hand correction wins"]
    H -->|no| R{"Function renamed<br/>since?"}
    R -->|yes| OLD["Old-name result retired"]
    R -->|no| CUR["Current"]
```

Load, node colours and the location picker all ask the same Python function,
so they agree. MATLAB and SQL viewers cannot see the rule. A **view** (a
saved, named query in the file) would give everyone the same answer.

**Technical.**
- Today: `current_record_ids` in `scidb/src/scidb/provenance/query.py` (one
  owner since P4, 2026-11-01): variant keys, plus four supersession rules
  (run-option families, the global run-option rule, renamed functions, hand
  saves replace).
- No materialized views in 2.0. A trigger-maintained cache table would have
  to update or delete its own rows when a newer result arrives, which the
  append-only rule forbids. So it is a plain view built on item 2's
  recursive query, with window functions / `QUALIFY` for "newest per group".
- MATLAB reads raw SQL (`raw_sql.m`), so this is the strongest one-owner
  argument on the page.
- **Append-only rule:** "latest row per key" is the same pattern every
  converted GUI table will need, so this view is the template for them.

**Effort:** largest; depends on item 2. **Payoff:** largest.

**Built (WP B3, 2026-12-08).** The rule is three table macros whose bodies
live in `provenance/query.py` (`current_record_macros`), created on every
open by `tables.ensure_macros` beside item 2's macros (TEMP copies on a
read-only connection):

| Macro | One row per | What it says |
|---|---|---|
| `scidb_current_run_options()` | (function, output variable) | the run-option set it last ran under |
| `scidb_record_variant(types, record_ids)` | record | its variant key (function, accumulated constants, consumed locations, PathOutput names, and for a figure its input variables: `figure_inputs`), `hand_save`, `run_option_stale`, `renamed_stale` |
| `scidb_current_record(types, include_excluded)` | saved record | `is_current`, and when not, `superseded_by`: `run_options_family`, `run_options`, `renamed`, `hand_save` or `newer_version` |

Any SQL client can ask `SELECT * FROM scidb_current_record() WHERE
is_current`. Every Python reader reads them: `current_record_ids`,
`current_records_by_schema_batch`, `latest_at_location_batch`,
`variant_keys_batch`, `run_option_superseded_records`,
`current_run_options`. Candidates start from `_record_save`, so a record
whose data was deleted or cleared (A9, D8, D9) is never current, and
excluded records (A5, `not_excluded_sql`) take part only with
`include_excluded`. MATLAB needed no change: `raw_sql.m` only wraps a
`where=` fragment for Python's filter and restates no "current" rule; a
MATLAB user who wants the rule in raw SQL selects from the macro.

Two known differences from the old Python walk, both finer (they split a
variant the old code merged): constants compare by their stored `repr`, so
`(1, 2)` and `[1, 2]` differ; and a function consuming one param with two
values upstream keeps both, where the old walk kept the last one it
visited. `scidb/tests/test_current_record_view.py` keeps the old code as an
oracle and checks both agree on each rule.

### 4. GUI undo: an automatic logbook instead of before-and-after photos

**Plain language.** Each canvas edit, the GUI photographs the canvas tables
before and after and compares the photos; undo restores the "before". Triggers
could write a logbook line as each row changes, with no photographs.

```mermaid
sequenceDiagram
    participant You
    participant GUI
    participant DB as Database
    You->>GUI: move a node
    GUI->>DB: photograph tables (before)
    GUI->>DB: make the change
    GUI->>DB: photograph tables (after)
    GUI->>GUI: compare photos, store the difference
```

**Blocked:** the canvas stores write with "insert, or update if already there",
which 2.0 refuses on triggered tables.

**Changed by the append-only rule.** Once the canvas tables are append-only,
the tables *are* the logbook: every edit is a new row, and the previous value
is still there. Undo appends the earlier value again (or removes a tombstone
by appending the row it hid). No before-and-after photos and no triggers.
The work is the conversion itself (the upserts, `UPDATE`s and `DELETE`s
counted in [Today's code against the rule](#todays-code-against-the-rule)),
not a DuckDB feature.

**Technical.**
- Today: `scistack-gui/scistack_gui/stores/history.py` diffs every
  `UNDOABLE_TABLES` table on its primary key around each handler (`layout.py`,
  `node_wiring.py`, `intent_store.py`, `pipeline_store.py`).
- Upserts counted 2026-12-07: `pipeline_store.py` 12, `layout.py` 3,
  `node_wiring.py` 3, `intent_store.py` 1, `history.py` 2. Each would need
  splitting into separate INSERT and UPDATE statements before triggers fit.
- **Measure the before/after reads first** (NOTE 2). Only worth doing if undo
  is measurably slow.

### 5. Deleting a variant: automatic cleanup of related records

**Plain language.** Deleting a variant removes its results and matching
lineage entries across several tables; Python does it table by table. An
`AFTER DELETE` trigger could do it (tested), but `_record`, `_invocation*` and
the rest insert with `ON CONFLICT DO NOTHING`, so every save would need
rewriting to make deletes easier.

**Technical.** Today: chunked `DELETE`s in
`scidb/src/scidb/store/variant_delete.py` (about line 654). `ON DELETE
CASCADE` is still a parse error. The escape hatch (`INSERT ... SELECT ...
WHERE NOT EXISTS`) works, but it touches the hottest write path.
**Recommendation: not now.**

**Changed by the append-only rule.** Deleting variables' data is the one
allowed delete, so this is the only place a `DELETE` trigger could ever be
used. Only the tables that trigger acts on would need the
`WHERE NOT EXISTS` rewrite (see
[Can `ON CONFLICT DO NOTHING` go?](#can-on-conflict-do-nothing-go)).
**Decided (project owner, 2026-12-07): lineage records are kept** when
variables' data is deleted. They are facts about what happened. Today both
sanctioned deletes remove them: `variant_delete._remove_rows` deletes from
`_invocation*`, `_run_invocation`, `_run`, `_run_outputs`, `_record_save` and
`_record`, and `clear_data` empties `_invocation*`, `_record` and
`_function_source`. Bringing them in line is its own piece of work. It also
has to settle what a kept `_record` row whose data is gone means to load,
node state and "which result is current" (item 3). The append-only guard
([plan](../../.claude/plan-duckdb-owned-state.md), WP A2) only marks these two
modules as the allowed exception; it doesn't change what they delete.

**Built (WP A9, 2026-12-07).** Both deletes now remove only the `<Type>_data`
rows and their `_record_save` save events, inside `allow_data_delete`. Every
lineage row stays. A record has data exactly when it has a save event. Most
readers already start from `_record_save`; node completeness and emptiness
were changed to check it. A clear appends one `_data_clear` marker row (`seq`
from `_append_seq`), the one owner of "cleared". Details:
[deleting-entries-with-data.md](deleting-entries-with-data.md), "Lineage is
kept".

### 6. Scratch copies in memory

**Plain language.** Python keeps scratch copies of a few small lists (which
variable types are registered, the schema-key kinds). Saves run as
all-or-nothing batches; when one fails and is undone, the copy may be wrong,
so extra code throws it away. If asking the database each time is fast, both
the copies and that cleanup code can go.

**Technical.** `DatabaseManager._forget_uncommitted_caches`
(`scidb/src/scidb/store/database.py:855`), registered through
`DuckConnection.add_rollback_listener`
(`sciduckdb/src/sciduckdb/connection.py:416`). Time the uncached reads first.

**Done (WP B4, decision D14).** The uncached reads were too slow (~4 ms per
restored value, ~10 ms per key), so the caches stay but follow the commit
revision (`sciduckdb.commit_log.current_revision`, ~0.5 ms, read once per
load call by `_check_schema_key_kinds`). A type registered inside an open
transaction is *unconfirmed* until a later save finds its row
(`SaveMixin._confirm_type`). The rollback listener and
`_forget_uncommitted_caches` are gone. Tests:
`scidb/tests/test_schema_key_kind_cache.py`.

**Effort:** small.

### 7. Smaller wins

- **Sanity checks in the file** (`CHECK` constraints), e.g. "a `__constant__`
  record has no `schema_id`". These refuse bad writes from MATLAB too.
- **Shared named queries** (table macros) for the SQL pieces Python copies
  between modules: the `meta_select` / `meta_from` fragments
  (`scidb/src/scidb/store/db_load.py`, about line 91) and `_DIST_INV`
  (`scidb/src/scidb/provenance/query.py:49`).
- **One-statement writes** of an entity and its edges, using a data-modifying
  CTE.

### Keep in Python

- Content hashing and the per-batch invocation-id memo (`inv_cache` in
  `provenance/save.py`, `inv_id_cache` in `run/foreach_save.py`): the ids come
  from scicanonicalhash.
- Filesystem caches (`_discovery_cache` in `provenance/state.py`, the entities
  cache in `project/entities.py`): they cache disk state, not database state.
- Re-entrant transactions in `DuckConnection.transaction`: there are no
  savepoints.
- `variable_content_fingerprint` is already computed in DuckDB. Never store
  its value: `hash()` is not guaranteed stable across DuckDB versions.

---

## Two upgrade risks

1. **One failed step now voids the whole batch.** In 2.0, *any* error inside
   an explicit transaction aborts it, including parser and binder errors
   ("table does not exist"); in 1.x those left it usable. Code that tries a
   statement inside `duck.transaction(...)`, expects it might fail and carries
   on, now hits `TransactionContext Error: Current transaction is aborted`.
   **Not yet audited**: grep for `try`/`except` around an `execute` inside a
   transaction block. Fallback: `SET default_transaction_invalidation_policy =
   'SYNTACTIC_ERRORS_DO_NOT_INVALIDATE'`. Related: `duckdb-transaction-safety.md`.
2. **Comment fixed later?** As of 2026-12-07, the comment by the DuckDB floor in
   `sciduckdb/pyproject.toml` says 2.x writes "storage format 999". The
   upstream migration guide says storage version 69. The conclusion holds:
   files made by 2.0 cannot be opened by 1.x, including an old MATLAB-side
   DuckDB.

---

# Part 2: GUI ↔ backend bug classes

## The pattern

Most GUI ↔ backend bugs written up in `docs/claude` share one shape:

> **The GUI needs to know a fact, but the fact is not written down anywhere it
> can read. So it infers it from indirect clues: timing, file events, error
> message text, its own memory.**

An inference works until the clues mislead (a slow disk, Windows wording an
error differently, a MATLAB run, a restart). Each time, the fix so far was a
smarter inference. Patching an inference fixes one bug; **recording the fact
in one place removes the class** (CLAUDE.md NOTE 4).

```mermaid
flowchart TD
    ROOT["Only one program can open<br/>the database file at a time"]
    ROOT --> A["G1. Who has the file right now?"]
    ROOT --> B["G2. Did the database change,<br/>and who changed it?"]
    ROOT --> C["G3. Is a run going,<br/>and how did it end?"]
    D["G4. Does this step need running?<br/>(two separate calculations)"]
    A --> S1["Per-request open/close, retry loops,<br/>parsing Windows/Linux error text,<br/>handing the file to MATLAB"]
    B --> S2["Canvas flicker, double refreshes,<br/>edits that briefly vanish (#23)"]
    C --> S3["Marker files, process-ID probing,<br/>'unknown' run outcomes"]
    D --> S4["Node colour and status chip<br/>can disagree"]
```

## G1. "Who has the database file right now?" (the root cause)

**Plain language.** DuckDB lets only one program open a file at a time. The
GUI backend, MATLAB and scripts all need the same file, so SciStack passes it
around like a single key to a shared instrument:

```mermaid
sequenceDiagram
    participant GUI as GUI backend
    participant File as project.duckdb
    participant ML as MATLAB
    GUI->>File: open (for one click)
    GUI->>File: close again, so MATLAB can get in
    ML->>File: open, hold for the whole run
    GUI-xFile: user clicks something: file busy
    Note over GUI: retry for 5 s, read the error text<br/>to see who holds it, give up
    ML->>File: close at the end
    GUI->>File: open again
```

DuckDB 2.0's **server mode** (the Quack extension, plus `ATTACH 'quack:...'`
and `CONNECT`) lets one long-running program own the file while everyone else
connects to it: a booking system instead of passing the key around. The GUI
backend is already the long-running program, so it would become the server.

**Machinery that exists only for the hand-off** (what G1 could retire):
- The refcounted, per-request open/close and the `"persistent"` /
  `"per_request"` connection policy in `scistack-gui/scistack_gui/runtime/db.py`
  (its own comment: a wrong policy is "a closed connection in a live process").
- Recognizing "file busy" by matching DuckDB's error wording, which differs on
  POSIX and Windows (`db.py`; the Windows form was once missed), plus the
  retry/backoff (`ACQUIRE_RETRY_TIMEOUT`).
- `external_db_access` and the sidecar hand-off
  (`matlab-run-database-ownership.md`; past hangs, todos #5 and #13).
- Deferring canvas refreshes while MATLAB holds the file
  (`extension/src/session.ts`, `matlabRunTracker.ts`).
- The lock-holder PID probe used to tell whether a MATLAB run is still going
  (`matlab/run_watch.py`, `db.probe_lock_holder`).
- One server process per open database, and refusing to open one file twice
  (`gui-multi-session.md`).

**One change point.** MATLAB writes through Python scidb
(`scimatlab/.../+scidb/get_database.m` calls `py.scidb.store.database.get_database()`),
so every writer goes through sciduckdb's connection layer (`connect_file`).
Pointing that at a server makes the GUI, scripts and MATLAB all clients.

**Status: untested.** `INSTALL quack` downloads from `extensions.duckdb.org`,
which was blocked from the assistant's sandbox (2026-12-07). Questions a
prototype must answer:
1. How often concurrent write transactions conflict (DuckDB aborts one of two
   conflicting writers), and whether scidb's saves need a retry.
2. Whether bulk saves are fast enough over the protocol.
3. What happens when no GUI is running (a script probably opens the file
   directly, as today).
4. Offline lab machines: the extension must be bundled, not downloaded.

**Next step:** a prototype on a machine that can install the extension, not
a plan.

## G2. "Did the database change, and who changed it?"

**Plain language.** When the `.duckdb` file changes, the VS Code extension
decides whether to redraw the canvas by **timing**:

```mermaid
flowchart LR
    W["File changed"] --> Q{"Did the server announce<br/>a write within 1 s?"}
    Q -->|yes| SKIP["Assume it was the GUI's own write:<br/>ignore it"]
    Q -->|no| M{"Does MATLAB seem<br/>to be running?"}
    M -->|yes| DEFER["Wait"]
    M -->|no| REFRESH["Redraw canvas"]
```

Every branch is a clock-based guess. Known results: canvas flicker and double
refreshes (GitHub #23), placed nodes and edges briefly vanishing (2026-10-22),
and the placement-id lookup trap showing up as the UI "reverting"
(`scistack_gui/ids.py`).

**The change.** A **revision counter in the database**, like a logbook page
number: every committed write bumps it and records who wrote (GUI, script or
MATLAB, plus process ID). The redraw rule becomes a fact: "the page moved and
the writer was not me".

```mermaid
flowchart LR
    W["File changed"] --> R["Read the logbook:<br/>page 412, written by MATLAB"]
    R --> D{"Newer than the page<br/>I last drew, and not mine?"}
    D -->|yes| REFRESH["Redraw"]
    D -->|no| SKIP["Nothing to do"]
```

**Technical.**
- Today: `extension/src/ownWrites.ts` (`OWN_WRITE_WINDOW_MS = 1000`) and
  `Session.onDbFileChanged` in `extension/src/session.ts`.
- Owner of the bump: sciduckdb's commit path (`DuckConnection.transaction` /
  `_commit`, plus autocommitted `execute` writes), since every writer, MATLAB
  included, goes through it. Audit for writes that bypass it.
- Not a trigger: an `UPDATE`/`DELETE` trigger would break the
  `ON CONFLICT DO NOTHING` saves (Part 1 feature table).
- **Append-only rule:** "bump a counter" must not be an `UPDATE`. Append one
  row per commit to a commit log (revision from a sequence, writer, PID,
  time); the current revision is the largest one.
- Without G1 the counter can only be read while the file is free, so the
  "wait during a MATLAB run" branch stays. The own-write timing guess goes.
- Per NOTE 2: log every refresh decision with the revision seen, the revision
  last drawn and the writer, and add a regression test that a GUI write
  followed by an external write still refreshes.

**Removes:** the "refresh decided by timing" class. **Effort:** small to
medium. Independent of G1: **the recommended starting point.**

## G3. "Is a run going, and how did it end?"

**Plain language.** The database's run log gets its row only when a run
**finishes**. While a run is going, "it's running" lives outside the database
in up to three places, which a GUI restart or a MATLAB crash can lose. Script
runs from a terminal are invisible until they finish.

**Technical.**
- The `_run` insert is in `scidb/src/scidb/provenance/save.py` (about line
  1615), after the results are saved.
- In-flight state today: `run_service._active_runs` (in-memory thread
  registry), `matlab/run_watch.py` `_tracked` plus marker files
  (`scidb.run_markers`, `<db stem>.runs/`) plus the lock-holder PID probe, and
  the extension's `MatlabRunTracker`.
- The change: append a "run started" row at **start** (PID, start time) and
  a second "run ended" row at the end (`finished` / `failed` / `cancelled`),
  never updating the first: the append-only rule. A run with a start row and
  no end row is running or crashed. A
  crashed run reads as "running, but its process is gone", checked against
  the stored PID instead of parsed from a lock error. Consumers: Runs console,
  node states, run report.
- Caveat: while MATLAB holds the file the GUI cannot read that row, so the
  full payoff needs G1. On its own it fixes restarts and after-the-fact crash
  detection.

## G4. "Does this step need running?": two calculations that must agree

**Plain language.** The node colour and the status chip answer the same
question with two separate pieces of code, kept in agreement by tests. A case
nobody tested can show a green node with a "not run" chip, or the reverse.
This is a backend two-owner problem, not a DuckDB one, but it surfaces in the
GUI.

**Technical.**
- Node colour: `check_node_state` (`scidb/src/scidb/provenance/state.py:371`):
  are all expected `(invocation_id, schema_id)` pairs present?
- Status chip: `step_status` / `needs_running` (`scidb/src/scidb/provenance/status.py`,
  about line 1115): per-location states.
- Agreement today: parity tests in `scidb/tests/test_pipeline_status.py`.
- The change: one owner, the other derived from it. First establish where they
  genuinely differ (variants, PathInput-only steps; `function-node-colour.md`)
  and time both.

**Effort:** medium.

## G5. Edits that bypass undo (lower priority)

Undo records only edits that pass through the handler choke point
(`api/handlers.py` `Handler.invoke` → `history.recording`), and file writers
must call `history.note_write` first. Forgetting either makes an edit silently
non-undoable. Triggers could capture every row change automatically, but are
blocked by the upserts (Part 1, item 4).

**Changed by the append-only rule.** If every edit is an appended row, no
edit can escape the record: undo reads the tables instead of a separate
recording. The handler choke point would remain only to group rows into
"one undo step".

## Part 2 summary

| # | The fact the GUI guesses | What removes the class | Needs DuckDB 2.0? | Effort | Status |
|---|---|---|---|---|---|
| G2 | Did the database change, and who did it? | Revision counter, bumped by sciduckdb's commit path | No | Small–medium | **Start here** |
| G4 | Does this step need running? | One calculation, the other derived | No | Medium | Ready to plan |
| G1 | Who has the file right now? | Server mode: one owner, everyone else a client | Yes (Quack) | Large | **Prototype first**; untested |
| G3 | Is a run going, how did it end? | "Started" row at start, "ended" row at end | No (full payoff needs G1) | Medium | After G1 |
| G5 | Was this edit recorded for undo? | Append-only canvas tables (the record is the tables) | No | Large | With the append-only conversion |

Suggested order: G2, then G4, then a G1 prototype; G3 after G1.

---

## Part 1 summary

```mermaid
quadrantChart
    title Payoff versus effort
    x-axis Low effort --> High effort
    y-axis Low payoff --> High payoff
    quadrant-1 Worth it, plan carefully
    quadrant-2 Do first
    quadrant-3 Optional
    quadrant-4 Not now
    Location IDs: [0.2, 0.7]
    Scratch copies: [0.15, 0.4]
    Sanity checks: [0.25, 0.35]
    Lineage in one query: [0.5, 0.6]
    Current-result rule: [0.85, 0.9]
    Undo logbook: [0.75, 0.3]
    Cascading deletes: [0.85, 0.25]
```

| # | Item | Effort | Payoff | Recommendation |
|---|---|---|---|---|
| 1 | Location IDs from the database's counter | Small | Removes a known bug type | **Do first** |
| 6 | Drop the scratch copies | Small | Less to go wrong | Time it, then do |
| 7 | Sanity checks, shared queries | Small | Guards against bad writes from MATLAB | When convenient |
| 2 | Lineage in one recursive query | Medium | Faster provenance | Do, checked against the old walk |
| 3 | "Current result" rule as a view | Large | Python and MATLAB agree | **Built** (B3): `scidb_current_record()` |
| 4 | Undo from append-only tables | Large | Removes the photographs and G5 | With the append-only conversion |
| 5 | Deletes by triggers | Large | Small | Not now; only variable-data tables could ever need it |
| — | Append-only conversion + sciduckdb guard | Large (about 100 statements) | The decided rule; unlocks 4 and G5 | **Built** (A1–A11): the guard is always on |

---

## How the claims were checked

- duckdb.org (including `/llms.txt`) refused connections from the assistant's
  sandbox. Sources used instead:
  - `llms.txt`: `https://raw.githubusercontent.com/duckdb/duckdb-web/main/llms.txt`
    (a 37-line index linking to `/docs/lts/` pages; no release notes in it).
  - Release notes: `https://github.com/duckdb/duckdb/releases/tag/v2.0.0`
    (2026-10-21, LTS) and `v2.0.1` (2026-11-20).
  - Announcement post and 2.0 docs, from the duckdb-web repo sources:
    `_posts/2026-10-21-announcing-duckdb-200.md`,
    `docs/2.0/sql/statements/create_trigger.md` (see its "Limitations"),
    `docs/2.0/sql/constraints.md`, `docs/2.0/sql/statements/create_table.md`,
    `docs/2.0/sql/query_syntax/with.md`, `docs/2.0/operations_manual/migration.md`,
    `docs/2.0/quack/overview.md`.
- Quack (G1) was **not** run: `INSTALL quack` failed because
  `extensions.duckdb.org` was unreachable. Its claims come from the docs only.
- Part 2's code facts (where `_run` is inserted, the 1 s own-write window, the
  two node-state calculations, MATLAB going through `py.scidb`) were read from
  the source on 2026-12-07; re-check the line numbers before acting on them.
- Every row of the feature table was run against DuckDB 2.0.1 in
  `/workspace/.venv-linux` with throwaway in-memory databases. To re-check after
  an upgrade, rerun the statements in the table; a minimal trigger and
  `ON CONFLICT` probe:

  ```python
  import duckdb
  c = duckdb.connect()
  c.execute("CREATE TABLE r(id VARCHAR PRIMARY KEY, x INT)")
  c.execute("CREATE TABLE log(id VARCHAR, op VARCHAR)")
  c.execute("CREATE TRIGGER td AFTER DELETE ON r REFERENCING OLD TABLE AS o "
            "FOR EACH STATEMENT INSERT INTO log SELECT id, 'd' FROM o")
  c.execute("INSERT INTO r VALUES ('a', 1) ON CONFLICT DO NOTHING")  # 2.0.1: NotImplementedException
  ```

- The append-only section's claims (duplicate insert aborts the transaction,
  the `WHERE NOT EXISTS` timings and its in-batch-duplicate failure, the
  `error()` refusal trigger, `extract_statements` types) were run the same
  way on 2.0.1. The timings are from one run on an in-memory database, so
  read them as "about the same", not as a benchmark.
