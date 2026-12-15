# Name rules: keys, derived keys, parameters

**Owner:** `scidb.store.key_names`. Every refusal and every "who has this
name" question goes through it. Do not compare names anywhere else.

## The rule

A schema key, a derived key and a parameter never share a name, and two names
that differ only by ASCII case count as the same name (`Group` = `group`).
ASCII only because that is DuckDB's rule for column names (`É`/`é` are
different columns), and the collision this prevents is a DuckDB one.

| You try to                              | Refused when the name is            | By |
|-----------------------------------------|-------------------------------------|----|
| add/rename a schema key                 | a derived key, a parameter, or another key in a different case | `schema_keys_change._refuse_taken_names`, `validate_schema_keys` |
| add/rename a derived key                | a schema key, a parameter, or a derived key in another case | `derived_keys._name_checked` |
| declare/rename a parameter              | a schema key                        | `key_names.parameter_name_refusal` (entities loader, GUI parameter service, declaration rename) |

A database that already breaks the rule opens normally; `key_names.conflicts`
logs each conflict once at open (`[names]`).

## Data columns are not names

A saved table may have a column called `Group` while `group` is a schema key.
That is allowed. `RecordStore.long_frame` selects keys under private aliases
(`__schema_key_N`) so the two never meet in one DuckDB frame (the Plot Studio
`KeyError: ['group', 'joint', 'movement'] not in index` of 2026-12). The
variable VIEW still renames the key column (`group_1`); `db_save` warns.

Deferred: treating such a column as the key itself.

## Fixing a conflict

The Schema Keys dialog lists each derived key named like a schema key (stored
before the rule, or clashing with a key being typed) with "Rename the derived
key" (`key_names.derived_key_conflicts`, endpoint `rename_derived_key`). The
derived key is the one renamed because records name the schema key.

The GUI and the MATLAB bridge reach all of this through `scidb`'s public
names (`scidb.parameter_name_refusal`, `scidb.key_chain_for`, ...), never
`scidb.store.*`: `test_scidb_boundary.py` in each consumer enforces it.

Tests: `scidb/tests/test_key_names.py`,
`scistackplotdb/tests/test_column_named_like_a_key.py`.
