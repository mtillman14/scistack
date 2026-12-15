# Surrounding whitespace is not part of a name

*Written 2026-12-15, after scistack-debug.log of that day.*

## What happened

`pandas.read_excel` gave one subject's sheet a column `" ROM - Left"` and
another's `"ROM - Left"`. ROM_df then held both, each NaN where the other
was filled; the Data view showed NaNs and a bar plot drew three columns for
two. Nothing said why.

## The rule, and its owners

Leading and trailing whitespace is taken off on the way IN. Inner
whitespace is part of the name.

| What | Owner | Where it is applied |
|---|---|---|
| A schema key value | `sciduckdb.codec.schema_str` (`_trimmed_key_value`) | every save AND every query, so both spell it alike |
| A table's column names, a dict's keys | `sciduckdb.trimmed_names` | `scidb` `save_batch` (`db_save_batch._names_trimmed`): every save is a `save_batch`; before typing and hashing |
| A derived key's name, levels, source | `scidb.store.derived_keys` (trimmed since it was written) | `set_derived_key`, `set_where_key`, `set_variable_key` |
| Names already stored that differ only by whitespace | `sciduckdb.differing_by_whitespace` | `scistackplotdb.source` warns when it builds a plot's table |

Details:

- **Two spellings in ONE table are joined when no row disagrees**
  (`db_save_batch._columns_joined`): each row takes whichever of
  `"ROM - Left"` / `" ROM - Left"` is filled (the table a concat of two
  sheets makes), with a WARN. If some row holds a DIFFERENT value in each,
  they stay two columns, saved as they are, with a WARN naming both:
  joining would throw one value away. A dict's colliding keys are never
  joined.
- **A value of only whitespace is left alone**: trimmed, it would be the
  empty value.
- **A custom (`to_db`) variable's value is not touched**: its class names
  the columns. Its metadata is trimmed.
- **The caller's DataFrame or dict is not changed**; the saved copy is.
- Non-string column names are not touched.

## Logs (`[whitespace]`, all WARN)

- `schema key value ' Hip' has surrounding whitespace: stored and queried as 'Hip'` (once per value, logger `sciduck`).
- `<Type>: N column name(s) had surrounding whitespace and are saved without it: {...}`
- `<Type>: column(s) that differ from another column only by surrounding whitespace were joined into it ...`
- `<Type>: column name(s) that differ from another column only by surrounding whitespace are saved AS THEY ARE ...`
- `<Type>: schema key value(s) had surrounding whitespace and are saved without it: ...`
- `derived key <name>: N level(s) had surrounding whitespace ...`
- `<measure>: N value(s) of <key> differ only by surrounding whitespace and are plotted as separate columns|levels`

## Data saved before this

Nothing stored is rewritten.

- A variable whose stored columns include an untrimmed name keeps them until
  it is saved again. The new save has a different column set, so it is
  refused with `ColumnSetChangedError` until the old records are deleted
  (`variable-column-set.md`).
- A record stored under an untrimmed KEY VALUE is no longer found by a query
  for it, because the query is trimmed too. Save it again.

## Tests

`sciduckdb/tests/test_whitespace_names.py` (the rules),
`scidb/tests/test_whitespace_names.py` (through a real save and load).
