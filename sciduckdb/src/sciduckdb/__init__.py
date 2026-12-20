"""sciduckdb: the codec and the locked connection. It creates no tables.

Modules: `codec` (values <-> DuckDB columns), `connection` (`DuckConnection`),
`commit_log` (one row per committed write: who changed the file),
`statement_timing` (per-statement time and a per-request tally),
`datetimes`, `append_only` (the append-only guard, always on), `append_log`
(the shape and writers of append-only log tables; call it as
`append_log.append(...)` / `append_log.remove(...)`). The tables of a
project database, `_schema` included, are scidb's (`scidb.store.tables`,
`scidb.store.sciduck.SciDuck`). This file is the facade; import from
`sciduckdb`, not from the modules.
"""

from .connection import (
    DatabaseFileTooNewError,
    DuckConnection,
    LockConflict,
    OPEN_LOCK_WAIT_S,
    TransactionRolledBackError,
    TransactionWaitTimeout,
    connect_file,
    raw_table_exists,
    lock_conflict,
)
from .append_only import AppendOnlyViolation, check_append_only
from . import append_log
from .append_log import LogTable, OldTableShapeError
from .commit_log import commit_revisions, set_writer_kind, writer_kind
from .statement_timing import StatementTally, statement_tally
from .codec import (
    schema_str,
    trimmed_names,
    differing_by_whitespace,
    bulk_df_to_storage_rows,
    column_type_change,
    describe_data_kind,
    dataframe_to_storage_rows,
    expand_struct_columns,
    nest_struct_columns,
    infer_data_columns,
    record_schema_mismatch,
    restore_types,
    storage_to_python,
    storage_to_python_column,
    unflatten_dict,
    value_to_storage_row,
    array_from_storage,
    count_nan_array_elements,
    count_null_list_elements,
)
from .datetimes import (
    DatetimeStorageError,
    is_datetime_meta,
    merge_tz_columns,
    storage_column_names,
    storage_column_types,
    stored_tz_companions,
    tz_column_name,
    tz_companions,
    user_column_types,
)

__all__ = [
    "append_log",
    "LogTable",
    "OldTableShapeError",
    "schema_str",
    "trimmed_names",
    "differing_by_whitespace",
    "DuckConnection",
    "DatabaseFileTooNewError",
    "connect_file",
    "raw_table_exists",
    "lock_conflict",
    "LockConflict",
    "OPEN_LOCK_WAIT_S",
    "TransactionRolledBackError",
    "TransactionWaitTimeout",
    "AppendOnlyViolation",
    "check_append_only",
    "commit_revisions",
    "StatementTally",
    "statement_tally",
    "set_writer_kind",
    "writer_kind",
    "array_from_storage",
    "count_null_list_elements",
    "count_nan_array_elements",
    "restore_types",
    "storage_to_python",
    "storage_to_python_column",
    "infer_data_columns",
    "record_schema_mismatch",
    "column_type_change",
    "describe_data_kind",
    "value_to_storage_row",
    "dataframe_to_storage_rows",
    "expand_struct_columns",
    "nest_struct_columns",
    "bulk_df_to_storage_rows",
    "unflatten_dict",
    "DatetimeStorageError",
    "is_datetime_meta",
    "merge_tz_columns",
    "storage_column_names",
    "storage_column_types",
    "stored_tz_companions",
    "tz_column_name",
    "tz_companions",
    "user_column_types",
    "RowListTypeError",
]
