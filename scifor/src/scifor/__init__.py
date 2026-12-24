"""scifor: Standalone for_each batch execution for data pipelines.

Works with plain DataFrames. No database required.

Example:
    import pandas as pd
    from scifor import set_schema, for_each, Col

    set_schema(["subject", "session"])

    raw_df = pd.DataFrame({
        "subject": [1, 1, 2, 2],
        "session": ["pre", "post", "pre", "post"],
        "emg":     [0.1,  0.2,  0.3,  0.4],
    })

    result = for_each(
        lambda signal: signal.mean(),
        inputs={"signal": raw_df},
        subject=[1, 2],
        session=["pre", "post"],
    )
"""

from .colname import ColName
from .column_selection import ColumnSelection, column_value
from .project.discovery import (
    BENIGN_TOPLEVEL_CALLS,
    ModuleWalkError,
    PathInsert,
    PathInsertAll,
    TopLevelSideEffect,
    WalkResult,
    find_top_level_side_effects,
    headless_matplotlib,
    is_test_modname,
    is_test_path,
    purge_module,
    read_project_name,
    sibling_import_dirs,
    walk_package,
)
from .each_of import EachOf, require_alternatives
from .failures import (
    BLAME_VALUES,
    ON_ERROR_VALUES,
    ActionableError,
    ComboFailure,
    FailureFrame,
    FailureGroup,
    StoppedRun,
    UserTypeError,
    UserValueError,
    blame_on,
    call_user_function,
    classify_blame,
    stopped_run_of,
    user_value_seam,
    validate_on_error,
)
from .filters import Col, ColFilter, CompoundFilter, NotFilter
from .distribute import DistributeError
from .fixed import Fixed
from .hooks import LoopHooks
from .foreach import (
    ColumnFunctionError,
    ForColumnsError,
    NoDataError,
    for_each,
    MissingSchemaKeyError,
    resolve_selected_columns,
    spread_nested_results,
    spread_output_frame,
)
from .locations import (
    LocationFilter,
    filter_combo_indices,
    filter_combos,
    narrow_frame,
    narrow_inputs,
)
from .merge import MERGE_HOWS, Merge
from .options import DB_ONLY_KWARGS, FOR_EACH_OPTIONS, UNSET, OptionSpec
from .outputs import COLUMN_NAME_ATTR, output_column_name
from .pathinput import (
    PathInput,
    clear_listing_cache,
    key_regex_is_digit_only,
    key_regex_pattern_error,
)
from .project.root import (
    clear_project_root,
    enter_project_root,
    get_project_root,
    project_root,
    set_project_root,
)
from .pathoutput import PathOutput
from .schema import (
    SchemaTree,
    as_tree,
    expand_schema_keys,
    format_schema_text,
    get_schema,
    get_schema_tree,
    parse_schema_text,
    set_schema,
)
from .signature import Argument, function_arguments
from .schema_types import (
    VALID_SCHEMA_KEY_TYPES,
    SchemaKeyTypeError,
    canonical_numeric_value,
)

# The release tag owns the version (hatch-vcs writes it into the installed
# metadata); "0.0.0" marks a source tree that was never installed.
from importlib import metadata as _metadata  # noqa: E402

try:
    __version__ = _metadata.version("scifor")
except _metadata.PackageNotFoundError:
    __version__ = "0.0.0"

__all__ = [
    # Schema
    "set_schema",
    "get_schema",
    "get_schema_tree",
    "SchemaTree",
    "as_tree",
    "parse_schema_text",
    "format_schema_text",
    "expand_schema_keys",
    # Schema-key types (numeric / string)
    "VALID_SCHEMA_KEY_TYPES",
    "SchemaKeyTypeError",
    "canonical_numeric_value",
    # Batch execution
    "for_each",
    "LoopHooks",
    "ColumnFunctionError",
    "ForColumnsError",
    "NoDataError",
    # Failure records + on_error (docs/claude/error-surfacing.md)
    "ComboFailure",
    "FailureFrame",
    "FailureGroup",
    "StoppedRun",
    "stopped_run_of",
    "ON_ERROR_VALUES",
    # Who can fix a failure (docs/claude/error-surfacing.md)
    "ActionableError",
    "UserTypeError",
    "UserValueError",
    "blame_on",
    "call_user_function",
    "BLAME_VALUES",
    "classify_blame",
    "user_value_seam",
    "validate_on_error",
    "DistributeError",
    "MissingSchemaKeyError",
    "spread_nested_results",
    "spread_output_frame",
    "DB_ONLY_KWARGS",
    "FOR_EACH_OPTIONS",
    "OptionSpec",
    "UNSET",
    "output_column_name",
    "COLUMN_NAME_ATTR",
    # Input wrappers
    "Fixed",
    "Merge",
    "MERGE_HOWS",
    "Argument",
    "function_arguments",
    "ColumnSelection",
    "column_value",
    "resolve_selected_columns",
    "ColName",
    "EachOf",
    "require_alternatives",
    "PathInput",
    "PathOutput",
    # Location selection
    "LocationFilter",
    "filter_combos",
    "filter_combo_indices",
    "narrow_frame",
    "narrow_inputs",
    # Rootless-PathInput resolution base
    "set_project_root",
    "get_project_root",
    "project_root",
    "clear_listing_cache",
    "key_regex_pattern_error",
    "key_regex_is_digit_only",
    "clear_project_root",
    "enter_project_root",
    # Filters
    "Col",
    "ColFilter",
    "CompoundFilter",
    "NotFilter",
    # Discovery
    "walk_package",
    "WalkResult",
    "ModuleWalkError",
    "is_test_path",
    "is_test_modname",
    "read_project_name",
    "PathInsert",
    "PathInsertAll",
    "sibling_import_dirs",
    "purge_module",
    "BENIGN_TOPLEVEL_CALLS",
    "TopLevelSideEffect",
    "find_top_level_side_effects",
    "headless_matplotlib",
]
