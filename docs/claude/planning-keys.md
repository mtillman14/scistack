# Planning keys, ragged keys and "not recorded"

*Written 2026-12-06. Plan: `.claude/plan-planning-keys-ragged-unrecorded.md`.
Rules as data: `docs/claude/planning-keys-cases.json` (read by
`scidb/tests/test_planning_keys_cases.py`). Scenario tests:
`scidb/tests/test_unrecorded_key.py`.*

Formerly "between keys" (and the inventory's "Within"): the same setting,
renamed because "between" is a statistics word and the setting has nothing to
do with statistics.

## The one idea

Each schema key has a **role** that decides which data is **expected**:

| Role | Meaning (the words every surface shows: `key_roles.MEANINGS`) |
|---|---|
| **crossed** (default) | every value is expected under every combination of the other crossed keys |
| **planning** | each combination of these keys has its own expected values |
| **ragged** | each variable is expected only at the values it has under each condition (e.g. trial counts) |

The Schema Keys dialog draws the same small dataset under each role, beside it:
`key_roles.EXAMPLE` (data and answer), checked against the rule by
`scidb/tests/test_key_roles_example.py`; `RoleExample.tsx` only draws it.

And a record that leaves a key blank, while other records of the same
variable name it, sits at the value **not recorded** (shown `—`). It is
processed like any other value.

## What reads the roles, and what does not

**Only planned locations read them**: the data view's `present/expected`
footer, each step's verdict (✅ / ✕ N missing), and the inventory's default
grouping. A step that saves below its level (`distribute`, run per session,
saved per trial) is planned at its SAVED keys too, so trial counts are
compared across all of `_schema` within each planning group: GaitRite with
trials 1-10 reads ∅ missing at trial 11 once RawEMG saves it there (`trial`
crossed; never when it is ragged). **Runs, plots and Stat Studio never read them.** Declaring
`subject, task` planning keys does not change how a step pools subjects, how
a plot groups by task, or how Stat Studio classifies a factor as within- or
between-subject (Stat Studio derives that from the data itself).

"Not recorded" is different: it changes **runs** too, because before it
existed such records were never processed at all.

## The rule (exact)

`scidb.provenance.status.planned_locations(db, keys, variables=)`:

1. **Planning groups.** Each existing combination of the planning keys'
   values. With no planning key, the whole dataset is one group.
2. **Crossed keys.** Inside a group, the product of each crossed key's
   values found in that group (blank cells contribute no value).
3. **Ragged keys.** Under each crossed combination (a *condition*), only the
   combinations of the ragged keys found there. A condition with none is ONE
   location that **leaves the ragged keys out**: "all trials", shown
   `(all)`. Not when a not-recorded location (4) already stands there: that is
   the same place, and an `(all)` row beside it could never be filled.
4. **Not recorded is found, never expected.** Every location of the step's
   variables' records with a not-recorded key is added as it is, never
   crossed with other values.

### Ragged values are each variable's own

"Found there" in step 3 is `status._own_values`: the variable has data there,
OR every input of one use of its step does, OR the step last failed there, OR a
file is waiting there. So 15 GAITRite and 3 EMG trials leave nothing missing.

- Its cost: raw data that should exist but was never saved or found is not
  reported. When instruments record the same trials and a lost one must show,
  leave `trial` **crossed** and make every key around it **planning**
  (`subject`, `session`): each subject-session pair is a group, and a trial
  found there in one variable is expected in all of them. That gives up one
  thing: a session a subject never had is not reported either.
- A trial that failed is reported at the step that failed only. The step after
  it has no input there, so it does not count that trial and can read ✅.
- From 2026-12-21 to 2026-12-31 a project-wide setting (`_ragged_shared`) chose
  between the two readings. Removed (user, 2026-12-31): one setting could not
  fit a project mixing both kinds of instrument, and the roles already say it. A
  database may still hold the table; nothing reads it.
- "One use": a function used twice, reading A and reading B, is expected where
  either use could run (`_Step.site_inputs`), not only where A and B both are.
- An input saved above the ragged keys counts as present at each value; an own
  record or failure must name every ragged key to count.
- A condition where nothing is found is still one `(all)` location.
- An exclusion at a value no longer expected is not listed; it stays stored.

Tests: `scidb/tests/test_ragged_own_values.py`.

Two spellings, never confused:

| In a location dict | Means | Shown |
|---|---|---|
| key holds `None` | not recorded (the record leaves this key blank) | `—` |
| key left out | every value (a ragged key's empty condition) | `(all)` |

Everything is decided by **key sets, not key positions**: a key appended
after `trial` with `extend_schema_keys` (`knee_height`) plans exactly as if
it had been declared before `trial` (`TestKeyAddedLater`).

## "Not recorded" (`scidb.store.unrecorded`)

Only records whose data is present count (`deleted_records.has_data_sql`, since
2026-12-21): a deleted record keeps its lineage row but plans and runs nothing.

For one variable V and one key k:

| V's records | What it means | Effect |
|---|---|---|
| k blank in **every** record | V does not have k (a task-level result) | unchanged: the coarse-input rule drops the column and V's value is reused for every k below it (`coarse-level-inputs.md`) |
| k blank in **some** records | those records do not name k | they sit at k = `None`: iterated, matched, saved blank, planned where found |

The run (all in `scidb/run/foreach_prepare.py` and the key-match owner):

- **Values.** A key resolved from the database (`[]`) gets `None` added when
  an input has it blank in some records (`_add_unrecorded_values`, Step 5b,
  after stringification so `None` is never spelled).
- **Matching.** `scifor.keys`: a missing combo value selects exactly the
  missing cells (`key-match-cases.json` 19-21). A real value still never
  matches a blank cell.
- **Existence.** Combinations with a `None` are checked against the input
  variables' own records (`blank_combinations`), never the whole `_schema`,
  whose coarse rows of other variables are blank everywhere.
- **Record index.** `groupby(..., dropna=False)`; a blank cell is `""` in the
  location tuples, the same `""` a coarse input's missing axis uses
  (`location_text`, THE spelling, also used by `RecordPool`).
- **Save.** `_split_metadata` leaves a blank schema-key value out, so the
  output is stored NULL, never the text "None".

## Worked example: the balance study

Schema `[subject, session, task, eyes, shoes, trial]`, task "single-leg
balance". Roles: `subject, session, task` planning; `trial` ragged; `eyes`,
`shoes` crossed.

| Group | Records | Planned |
|---|---|---|
| S1 (eyes only) | open: trials 1-3, closed: 1-2 | the 5 recorded trials at shoes `—` |
| S2 (shoes only) | on: 1-2, off: 1-3 | the 5 recorded trials at eyes `—` |
| S3 (both) | open-on 1-3, open-off 1-2, closed-on 1-2 | those 7, plus closed-off `(all)` |

S3 closed-off reads ↓ missing input. If that condition was not done, click it
in the data view and **Exclude here…** with a reason: the exclusion names
every key but `trial`, so it covers any trial there, and the step reads ✅.

## Warnings (notes on the step and the data view column)

- **A group mixing blank and named values** for one key (P4 has 6 records
  with no shoes value and 12 with): usually new sessions that added a
  condition, or the same trials saved twice (a correction; a save with a
  different key set never replaces a record). Re-save with the key or
  exclude the old ones. (`unrecorded.mixed_groups`)
- **Data at an excluded location**: runs skip it; include it again if it
  belongs in the analysis.

## Owners (NOTE 4)

| Concept | Owner | Consumers |
|---|---|---|
| a key's role | `scidb.store.key_roles` (table `_schema_key_role`) | planned locations, inventory default, the schema canvas's selected-key strip (`data_view` part `roles`; saved by `save_schema_drawing`), bundle |
| which keys are blank in some records | `scidb.store.unrecorded.partial_keys` | run value resolution, planned locations, status matching |
| a not-recorded location's spelling | `unrecorded.location_text` (`""`), `UNRECORDED_TEXT` (`—`) | rid index, `RecordPool`, data view |
| what a combo value selects | `scifor.keys` | `for_each` (both languages), CSV export |
| planning groups and crossed values | `inventory.strata_of` | `planned_locations`, inventory |
| planned locations | `status.planned_locations` | step verdict, data view, a distributed output's saved locations (`status._at_saved_keys`) |

## Limits

- An exclusion cannot name "blank": excluding a `—` cell leaves that key out
  of the exclusion, so it covers every value of the key at the rest of the
  location. Exact when the group has no other value for that key (the usual
  case, and your consistency rule); in a mixed group it also excludes the
  named values.
- Not built: re-keying existing records (`—` → a value), a fill value at
  load time, a per-group "ragged ok" mark. (Inserting a key between used keys
  and moving used keys are built since 2026-12-06: `branched-schema-keys.md`.) The hidden Expected Locations feature (`expectation.py`,
  `sharing = per_parent`) holds a ragged-like idea of its own; it stays
  hidden and must read `key_roles` if it is ever shown again.
- The MATLAB loop uses the same Python masks. A blank key reaches MATLAB as
  `[]` (JSON null) and comes back so; `bridge/entry.py` `_blank_keys_as_none`
  makes it `None` again. A list is refused as a record's key value on save
  (`_refuse_listed_keys`): until 2026-12-26 one was saved as the text `[]`.

## A loader and the keys its path does not name (2026-12-24)

A step fed only by files and Parameters takes a key's values from the path
(`{trial}`), from the tab's **Within** (`task = STS`), or from the call. It
never takes them from the database: one sit-to-stand file, whose path names no
trial, was saved as the 15 trials another task had.

| The path names `{trial}`? | Then `trial` is |
|---|---|
| yes | what the files say |
| no, and the tab is within one trial | that value |
| no | left blank ("not recorded" beside records that name it) |
| the path names **no** key at all (one norms file) | every location, as before: that is what such a call says |

A tab within ONE value of a key also supplies it when the step does not iterate
the key, if the output's other records name it. An output no record of which
names the key (demographics per subject) keeps its own level.

Owners: `foreach_prepare._keys_the_paths_cannot_supply`,
`_add_scoped_key_the_output_names`. Both log a `[loader]` line. The PathInput
panel's "Show where files will be saved" (`path_input_service.save_locations`)
uses the run's own discovery. Test: `test_loader_unnamed_key_status.py`.
