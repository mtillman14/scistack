# Plan: planning keys, ragged keys, and the "not recorded" value

*Drafted 2026-12-06. Tests: `scidb/tests/test_unrecorded_key.py` (written
first; they fail until the stages below land). Live doc after landing:
`docs/claude/planning-keys.md`.*

## Why

A balance study: schema `[subject, session, task, eyes, shoes, trial]`, task
"single-leg balance". Some subject/session groups record only `eyes`, some only
`shoes`, some both. Within a group the keys are consistent; trial counts differ
between conditions, and that is fine.

**Diagnosed 2026-12-06** (`test_unrecorded_key.py`, before any fix): a record
that leaves a key blank while other records of the same variable name it
**vanishes everywhere, silently**:

| Layer | What happened to P3 (shoes blank) | Cause |
|---|---|---|
| run | 0 outputs | `for_each` iterates `shoes ∈ {on, off}` (`distinct_schema_values` skips NULL); THE key-match rule says a missing cell matches nothing (`scifor.keys.series_mask`, `key-match-cases.json` 7 and 14) |
| planned locations | 0 | `strata_of` collects levels with `distinct_schema_combinations` (skips NULL); a key with no level makes the stratum's product empty |
| step status | nothing listed for P3 | planned is empty, so the step can read ✅ while P3 never ran |

Adding data can also make old data vanish: P4's 6 shoes-less records are fine
while no record has `shoes`, and drop out of runs and status the moment a
shoes on/off session is saved (Case 2).

Separately, the setting called **between keys** is misnamed: it only affects
planned locations, but "between" is a statistics word (Stat Studio) and the
inventory calls the same setting `within`, its opposite. One concept, two
names, both misleading (NOTE 4).

## Decisions (user, 2026-12-06)

1. **Planning keys** replaces "between keys" and the inventory's "within".
2. **Not recorded** is a value: a key blank in some records of a variable is
   processed as its own value, shown `—`, never stored as text.
3. **Ragged keys**: a key whose values are not expected to line up across
   conditions (trial). A key-level setting only; no per-group "ragged ok"
   mark (exclusions already accept a single gap).
4. A condition someone did not do is accepted with **Exclude here…** on its one
   "all trials" row.
5. Everything is decided by **key sets, not key positions**, so a key appended
   after `trial` (`knee_height`) behaves as if declared in place.
6. **Not in this plan:** re-keying existing records (`—` → a value), a per-key
   fill value at load time, inserting an unused key between used keys, a
   per-group "ragged ok" mark.

## The rule (exact)

Each schema key has one **role**: `crossed` (default), `planning`, or `ragged`.

1. **Unrecorded keys.** For a variable V, key k is *unrecorded-in-some* when
   some of V's current records name k and some do not. Only then do V's blank
   records get the value **not recorded** at k (`None` in a location dict,
   rendered `—`). A key blank in EVERY record of V is not a key of V (the
   existing coarse-input rule, `coarse-level-inputs.md`); nothing changes there.
2. **Not recorded is found, never expected.** It is never crossed with other
   values. A location containing `None` is planned only where a record of the
   step's variables actually sits.
3. **Planning groups.** The existing combinations of the planning keys' values
   (a planning key may itself be `None` per rule 1).
4. **Within a group:** the crossed keys' real values (found in the group) are
   crossed. For each such condition, a ragged key takes only the values found
   under that condition. A condition with no record at all is ONE location that
   leaves the ragged key out ("all trials"). **Absent key = every value;
   `None` = not recorded.** Never the other way round.
5. **Planned locations** = rule 4's locations ∪ rule 2's found locations.
6. **Runs** iterate the same values: `None` is added to a key's value list
   when an input has that key unrecorded-in-some; a `None` combo value matches
   exactly the blank cells; an output at such a location is saved with the key
   not named (NULL).

Worked examples, as data: `docs/claude/planning-keys-cases.json` (stage 5).

## Owners (NOTE 4)

| Concept | Owner | Consumers |
|---|---|---|
| a key's role (crossed / planning / ragged) | `scidb.store.key_roles` (replaces `between_keys`); table `_schema_key_role` | planned locations, data view, inventory default, Schema Keys dialog, bundle |
| which keys are unrecorded-in-some, per variable | `scidb.store.unrecorded.partial_keys(db, variables)` (one SQL query over `_record` ⋈ `_schema`) | `for_each` value resolution and pre-filter, planned locations |
| what a combo value selects (incl. `None` → blank cells) | `scifor.keys` (THE key-match rule) + MATLAB `numeric_mask`/`text_mask`; spec `key-match-cases.json` | `for_each` (both languages), `_filter_df_for_combo` |
| planning groups and their levels, ragged per condition | `scidb.provenance.inventory.strata_of` | `status.planned_locations`, inventory |
| planned locations | `scidb.provenance.status.planned_locations` | step verdict, data view |
| how `None` and "all" are shown | `scidb.provenance.data_view` (words); frontend renders the given text only | data view, CLI |

## Stages (one commit each; the user runs the suites between)

**Order (user, 2026-12-06):** 0, 2, 3, 1, 4, 5. The data loss (stages 2-3) goes
first; the rename (stage 1) is cosmetic. Diagnostic run 2026-12-06: 3 of 13
pass; appending a key (`knee_height`) also hides every older record, the same
bug as Case 2.

### Stage 0 — tests and diagnostics (this commit)

- `scidb/tests/test_unrecorded_key.py`: P3 diagnostic (run, planned, status),
  task-level input stays task-level, mixed levels in one variable, Cases 2 and
  3, the balance design with ragged trial and the one-step exclusion, the
  appended `knee_height`.
- Logging (NOTE 2), added in the stages that own them:
  - `[unrecorded] <var>: key(s) {shoes: 4 of 20 records blank}` (DEBUG; INFO
    once per run when it changes what is iterated)
  - `[status] planned_locations(...): groups=N crossed=… ragged=… found_blank=M`
  - `for_each`: `added 'not recorded' to {shoes} (blank in some records of UkRaw)`

### Stage 1 — rename to planning keys, one role per key

- `scidb.store.key_roles`: `key_roles(db) -> {key: role}`, `planning_keys(db)`,
  `ragged_keys(db)`, `set_key_roles(db, planning=, ragged=)`. Append-only table
  `_schema_key_role(key, role, declared_at)`; newest row per key wins. A key
  has exactly one role, so "both planning and ragged" cannot be stored.
- Remove `between_keys.py` and `_schema_key_between` (beta: no migration, no
  shim; memory `no-migration-in-beta`). `test_pipeline_status.py`'s between
  tests move to the new names.
- Inventory: `schema_inventory(within=)` → `planning=`; CLI `--within` →
  `--planning`; `StratumSummary` wording.
- GUI: Schema Keys dialog shows a role per key (Crossed / Planning / Ragged)
  with one sentence of help each; handler `set_between_keys` → `set_key_roles`
  (same `data_view` part list: `between` → `roles`).
- Bundle: manifest carries `key_roles`; `bundle._value_free` classification.
- `_roles()` in the test file switches to `set_key_roles` (the one place).

### Stage 2 — "not recorded" in runs

- `scifor.keys.series_mask` (and MATLAB `numeric_mask` / `text_mask`): a
  missing combo value selects the missing cells. New `key-match-cases.json`
  cases (`text_missing_selects_missing`, `float_missing_selects_missing`) read
  by both language test suites. Search every `series_mask` caller first
  (`findReferences`) for one that relies on "missing matches nothing".
- `scidb.store.unrecorded.partial_keys`.
- `foreach_prepare` step 2: append `None` to a resolved key's values when an
  input has it unrecorded-in-some. Step 9 pre-filter: existing combos come
  from the INPUT variables' records with NULL kept for partial keys (never the
  whole `_schema`, whose coarse rows of other variables would add `None`
  everywhere).
- `foreach_save`: a `None` key is not named in the save (verify
  `get_or_create_schema_id`; `TestRun` pins shoes saved blank).
- scifor standalone (`_distinct_values_from_inputs`): same rule for DataFrame
  inputs (a partially blank column adds `None`).
- Check: does a step's past-run identity change when its iteration keys grow
  (`iteration-level-identity.md`)? `TestDataAddedLater` pins the visible
  outcome (18 outputs, all present); log the decision.
- Hot spot: changes stay in `foreach_prepare.py` / `foreach_save.py`, not
  `foreach.py`.

### Stage 3 — planned locations, ragged keys, status matching

- `strata_of`: planning keys may be `None` (rule 3); crossed real values per
  group; ragged per condition; empty condition → one location without the
  ragged key.
- `planned_locations(db, keys, variables=)`: the step's variables (inputs ∪
  outputs) supply rule 2's found locations via `partial_keys`.
- `status._project` / `_InputPresence`: `None` in a planned location matches a
  blank record cell; an absent key matches any value (as exclusions do).
- Exclusions: an exclusion naming every key but the ragged one covers the
  "all trials" row (already true; `TestBalanceDesign` pins it).

### Stage 4 — two warnings (no behaviour change)

- **Mixed in one group:** a planning group where a key is blank in some
  records and named in others (Case 2/3): a step note and a run-report "What
  looks odd?" line: "P4 Task A: 6 records have no shoes value, 12 do. If the
  earlier ones were shoes=on, re-save them with shoes or exclude them."
- **Data at an excluded location:** records exist where an exclusion governs:
  "S3 closed/off is excluded (condition not done) but has 3 records."

### Stage 5 — data view and docs

- Data view: `None` cells read `—` ("not recorded"); the ragged empty row
  reads `(all trials)` (the key's name, from the backend). Exclude… on that row
  sends the keys without the ragged key.
- `docs/claude/planning-keys.md`: the exact meaning, the three roles, the
  rule above, owners, what planning keys do NOT affect (runs, plots, Stat
  Studio), the balance-study worked example, the appended-key note.
  `docs/claude/planning-keys-cases.json` holds the examples; a test reads it.
- README glossary line; `docs/claude/README.md` index; update
  `pipeline-status.md` (vocabulary), `data-inventory.md` (Within → planning),
  `branched-schema-keys.md` (appended keys and `—`), `key-match-cases.json`
  `about`.

## Status (2026-12-06)

All stages written in one pass (stage 3 needed stage 1's `key_roles` for the
ragged role, so 1 landed with it). Run 2026-12-06 in `.venv-linux`: the whole scidb suite (sharded), scifor
(1113) and the touched GUI tests pass; frontend `tsc` + `npm test` (645) pass.
One fix from that run: a resolved output's notes (the two warnings) now reach
the step verdict (`step_status`). Extra fixes found
while reading the run path: numeric canonicalization passes `None` through
(`scifor.schema_types`), the skip-computed gate compares a blank key with
`IS NULL` (`foreach._find_skip_gate_record`), merge lineage spells a blank
cell and a `None` combo value the same (`merge_lineage._key_cell`).
Open risk: `check_node_state` (`expected_invocations_for_function`) may not
predict not-recorded combos, so its red/green could differ from the step
verdict for such locations; no test covers it yet.

## Not built (backlog)

- Re-key existing records (`—` → a value). Fix at the source instead; today:
  re-save and exclude the `—` copies.
- Per-key fill value at load ("shoes not given → on").
- Inserting an unused key between used keys (the "used key keeps its parent"
  fence is not yet understood).
- The hidden Expected Locations feature (`expectation.py`, `sharing =
  per_parent`) is a second, hidden owner of a ragged-like idea. It stays hidden
  and unchanged; if it is ever shown again it must read `key_roles`.

## Risks

- Changing "missing matches nothing" is a key-match rule change in both
  languages; every caller must be checked.
- `partial_keys` is one more query per run and per status call; time it in the
  existing `[timing]` lines.
- A planning key that is `None` for some groups (rule 3) is new territory for
  the inventory's collapse; covered by the cases file.
