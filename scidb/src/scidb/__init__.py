"""
SciStack: Scientific Data Versioning Framework

A lightweight database framework for scientific computing that provides:
- Type-safe serialization of numpy arrays, DataFrames, and custom types
- Automatic content-based versioning
- Flexible metadata-based addressing
- DuckDB storage for data and lineage (via SciDuck)

Example:
    from scidb import configure_database, BaseVariable
    import numpy as np

    # Setup (single DuckDB file for data + lineage, auto-registers types)
    db = configure_database("experiment.duckdb", ["subject", "session"])

    class RawSignal(BaseVariable):
        schema_version = 1

    # Save/load
    RawSignal.save(np.array([1, 2, 3]), subject=1, session="A")
    raw = RawSignal.load(subject=1, session="A")

Public surface:
    ``scidb`` (this module) is the user API and ``scidb.inspect`` the read
    API. Other SciStack packages may also import the internal modules listed
    in ``SUPPORTED_MODULES`` below, and nothing else. Each consumer package
    has a boundary test that enforces this. The internal half of the list is
    what consumers use today; it is meant to shrink, not grow.
"""

# From scifor (Layer 1) — Fixed/ColName/EachOf are the same classes scidb
# constructs and reads; scidb has no class definitions of its own for these
# anymore, only the DB-aware loading/orchestration around them (see
# foreach.py). ColumnSelection and Merge are the two exceptions: scidb
# exports its own thin subclass of each (see column_selection.py, merge.py)
# adding DB-only methods with no scifor equivalent -- comparison operators
# (MyVar["col"] == value) + .load() for ColumnSelection, a schema-id-keyed
# .to_csv() for Merge (scifor's own .to_csv() only knows how to join
# already-in-memory DataFrames, not load variable types from a database).
from scifor import (
    Col,
    ColName,
    EachOf,
    Fixed,
    LocationFilter,
    PathInput,
    PathOutput,
    get_schema,
    set_schema,
)

from scidb.model.across_variants import AcrossVariants
from scidb.artifact_stamp import read_artifact_stamp, stamp_artifact
# default_output_name / next_instance_name: the GUI names plot instances with
# them (scidb.model.figure_identity is not in SUPPORTED_MODULES).
from scidb.model.figure_identity import (
    DEFAULT_FIGURE_TEMPLATE,
    FIGURE_PATH_PARAM,
    FigureRecord,
    default_output_name,
    implicit_figure_type_name,
    is_figure_type,
    load_figure,
    next_instance_name,
    takes_argument,
    unfilled_arguments,
)
from scidb.model.column_selection import ColumnSelection
# A Merge constituent as data: the GUI stores Merge ports with it and
# builds runs and identity keys from it (scidb.model.merge is not in
# SUPPORTED_MODULES).
from scidb.model.merge import (
    constituent_from_spec,
    constituent_key,
    constituent_spec_from_key,
)
# The per-combination Merge variant refusals the MATLAB bridge ships
# (scidb.run.merge_lineage is not in SUPPORTED_MODULES).
from scidb.run.merge_lineage import merge_refusals_at
from scidb.model.parameter import Parameter
from scidb.store.database import configure_database, get_database, is_empty, using_db
# Which columns a variable's table has: the GUI's column picker reads it
# (scidb.store.db_load is not in SUPPORTED_MODULES).
from scidb.store.db_load import table_data_columns
from scidb.project.discover import (
    DiscoveryResult,
    ModuleError,
    ModuleExports,
    PackageResult,
    discover_module,
    scan_package,
    scan_project,
)
from scidb.model.roles import FUNCTION_ROLES, function_role
from scidb.figure_hooks import FigureHookError, FigureInfo, apply_figure_hooks, is_figure_hook
# Public names for the GUI (scidb.figure_hooks is not in SUPPORTED_MODULES):
# finishing a figure with given hooks, resolving the project's, and the
# "New hook" starting file.
from scidb.figure_hooks import before_settings as figure_hook_settings
from scidb.figure_hooks import finish as finish_figure
from scidb.figure_hooks import is_before_hook_candidate
from scidb.figure_hooks import resolve_hooks as resolve_figure_hooks
from scidb.figure_hooks import template_source as figure_hook_template
# The MATLAB bridge notes that hooks do not run on a MATLAB figure.
from scidb.figure_hooks import note_skipped_language
from scidb.figure_hooks import set_figure_hook_lookup
from scidb.run.figure_preview import preview_figure
from scidb.run.foreach_load import save_figure
from scidb.run.plot_template import plot_function_template
from scidb.figure_hooks import opted_out as opted_out_of_figure_hooks
from scidb.model.exceptions import (
    AmbiguousParamError,
    AmbiguousVersionError,
    ColumnSetChangedError,
    ColumnTypeChangedError,
    DatabaseLockedError,
    DatabaseNotConfiguredError,
    DuplicateLocationError,
    NotFoundError,
    NotRegisteredError,
    OutputSaveError,
    PipelineCycleError,
    ReservedMetadataKeyError,
    SchemaKeyTypeChangeError,
    SchemaKeyTypeConflictError,
    SchemaKeyTypeError,
    SchemaKeysMismatchError,
    SciStackError,
)
from scidb.store.exclusions import (
    exclude_schema,
    include_schema,
    list_exclusions,
    mark_missing_expected,
    mark_present_expected,
)
from scidb.model.filters import all_of, raw_sql, schema_key
from scidb.store.key_order_suggest import apply_key_order_suggestion, suggest_key_orders
# Who this process writes as in the commit log (sciduckdb.commit_log owns it):
# the GUI server and MATLAB's configure_database set it; scripts keep "script".
from sciduckdb.commit_log import set_writer_kind
from scidb.store.derived_keys import (
    DerivedKeyRefused,
    delete_derived_key,
    derived_key,
    derived_keys,
    formula_keys,
    kind_of as derived_key_kind,
    levels_of as derived_key_values,
    problem_of as derived_key_problem,
    parse_where,
    rename_derived_key,
    set_derived_key,
    set_variable_key,
    set_where_key,
)
from scidb.store.key_orders import (
    KeyOrderRefused,
    delete_key_order,
    key_order,
    key_order_for,
    key_orders,
    set_key_order,
)
from scidb.store.key_scope import KeyScopeRefused, key_scope, key_scopes, set_key_scope
from scidb.store.key_scope import within as within_key_scope
from scidb.store.canvas_facts import within as within_canvas_facts
# Public names for the GUI and the MATLAB bridge (scidb.store.key_scope,
# key_orders and key_names are not in SUPPORTED_MODULES): the values a key
# holds, the ambient scope merged into `locations`, a scope's key chain, the
# values scoped orders name, and why a parameter name is refused.
from scidb.store.key_scope import known_values as key_scope_known_values
from scidb.store.key_scope import current_records_within, types_without_data
from scidb.store.key_scope import with_scope as with_key_scope
from scidb.store.key_orders import chain_for as key_chain_for
from scidb.store.key_orders import stated_values as key_order_stated_values
from scidb.store.key_orders import assign_lanes, lane_key
from scidb.store.key_names import derived_key_conflicts as derived_key_name_conflicts
from scidb.store.key_names import parameter_name_refusal

# Batch execution (Layer 2 — DB-backed, no lineage)
from scidb.run.foreach import for_each
from scidb.run.foreach_config import ForEachConfig
from scidb.run.glue import (
    GlueChainOrderError,
    GlueError,
    GlueExtraInputError,
    GlueLanguageMismatchError,
    GlueOutputPathError,
    GlueRowsChangedError,
    GlueSchemaKeysAlteredError,
    GlueSpec,
    GlueUnboundParameterError,
)
from scidb.model.lineage_save import save
from scidb.model.log import Log
from scidb.model.merge import Merge
from scidb.run.pipeline import Pipeline, PipelineBinding, Step, active_pipeline, scistack
from scidb.store.rename import RenameReport, rename_functions
# "User Code Error", ...: the GUI's node badge says it beside the count
# (scidb.provenance.outcomes is not in SUPPORTED_MODULES).
from scidb.provenance.outcomes import error_label
from scidb.provenance.state import (
    check_combo_state,
    check_node_state,
    check_pathinput_node_state,
)
from scidb.model.variable import BaseVariable
from scidb.model.keep import Keep, without_keep
from scidb.model.variant import Variant, branch_param

# Imported last, and as a module rather than its contents: `entities` builds
# BaseVariable subclasses and Parameters, so it must come after both exist,
# and `from scidb import entities; entities.WINDOW` needs the module object
# itself -- attribute access on it is what resolves a declared name.
from scidb.project import entities  # noqa: E402
from scidb.provenance import intent  # noqa: E402

# The release tag owns the version (hatch-vcs writes it into the installed
# metadata); "0.0.0" marks a source tree that was never installed.
from importlib import metadata as _metadata  # noqa: E402

try:
    __version__ = _metadata.version("scistack-db")
except _metadata.PackageNotFoundError:
    __version__ = "0.0.0"

# THE list of scidb modules other packages may import (see the docstring).
# Read by every consumer's test_scidb_boundary.py through tools/import_layers.py.
SUPPORTED_MODULES: tuple[str, ...] = (
    # Public API
    "scidb",
    "scidb.inspect",
    # Internals consumers import today; remove an entry once nothing needs it
    "scidb.model.across_variants",
    "scidb.run.bindings",
    "scidb.store.clear_data",
    "scidb.store.emptiness",
    "scidb.store.schema_keys_change",
    # tree_from_db: the one owner of reading a database's schema keys AND their
    # parents out of the file, so the GUI reopens a branched dataset with its tree
    # (a plain key list would be refused as a different tree on reopen).
    "scidb.store.schema_tree_store",
    "scidb.model.column_selection",
    "scidb.store.database",
    "scidb.model.exceptions",
    "scidb.store.exclusions",
    "scidb.run.external_loop",
    "scidb.model.filters",
    "scidb.run.foreach",
    "scidb.run.foreach_config",
    "scidb.run.glue",
    "scidb.inspect.cli",
    "scidb.inspect.mutate",
    "scidb.inspect.variant_cards",
    "scidb.provenance.intent",
    # run_summaries: the one owner of what a run did; the GUI run report reads it (issue #17).
    "scidb.provenance.run_summary",
    # parse_values_text: the one owner of how a typed list of expected key
    # values is read, shared by `scidb expect` (inspect.cli) and the GUI's
    # expectation popup (expectation_service), so both accept the same text.
    "scidb.provenance.expectation",
    "scidb.provenance.inventory",
    "scidb.provenance.locations",
    "scidb.model.log",
    "scidb.model.parameter",
    "scidb.run.per_combo",
    "scidb.run.pipeline",
    "scidb.provenance.graph",
    "scidb.provenance.query",
    "scidb.model.roles",
    "scidb.run_markers",
    "scidb.run.schema_level",
    "scidb.provenance.state",
    "scidb.store.tables",
    "scidb.model.variable",
    "scidb.model.variant",
    "scidb.store.variant_pins",
    # record_exclusion owns "is this record excluded?" since the exclusion
    # became an append-only log (WP A5); the GUI's variable list filters with
    # its not_excluded_sql. run_lifecycle owns a run's started/ended/crashed
    # state (WP C2); the GUI's run watcher and side panel read it.
    "scidb.store.record_exclusion",
    "scidb.provenance.run_lifecycle",
    # Sidebar delete with undo (#26): variant_delete owns what a delete
    # removes, trash owns putting it back; the GUI's delete service and
    # history store call both.
    "scidb.store.variant_delete",
    "scidb.store.trash",
    # Step verdicts and the data view (GitHub #28): status owns a step's
    # verdict, data_view the variables x locations grid, key_roles the
    # declared planning / ragged keys, try_step the dry run of one step.
    "scidb.provenance.status",
    "scidb.provenance.step_group",
    "scidb.provenance.data_view",
    "scidb.store.key_roles",
    "scidb.store.unrecorded",
    "scidb.run.try_step",
    "scidb.store.versioned_store",
    "scidb.provenance.wirings",
    # Project runtime, model-bound (the model-free half is scifor.project)
    "scidb.project.bundle",
    "scidb.project.discover",
    "scidb.project.entities",
    "scidb.project.environment",
    "scidb.project.init",
    "scidb.project.library",
    "scidb.project.schema_map",
    "scidb.project.table_copy",
    "scidb.project.verify",
)

__all__ = [
    "table_data_columns",
    "RenameReport",
    "rename_functions",
    "error_label",
    # Core classes
    "BaseVariable",
    "Parameter",
    # Entities file (TOML) -- the writable declaration surface
    "entities",
    # Intent vs fact: statements about runs, resolved against provenance
    "intent",
    "schema_order",
    "aliases",
    "colors",
    # Discovery
    "scan_project",
    "scan_package",
    "discover_module",
    "DiscoveryResult",
    "PackageResult",
    "ModuleExports",
    "ModuleError",
    # Function role (process / plot / stat / glue) — one classifier, shared
    "function_role",
    "FigureHookError",
    "FigureInfo",
    "apply_figure_hooks",
    "finish_figure",
    "resolve_figure_hooks",
    "preview_figure",
    "save_figure",
    "plot_function_template",
    "opted_out_of_figure_hooks",
    "figure_hook_settings",
    "set_figure_hook_lookup",
    "is_before_hook_candidate",
    "figure_hook_template",
    "note_skipped_language",
    "is_figure_hook",
    "FUNCTION_ROLES",
    # Configuration
    "configure_database",
    "get_database",
    "is_empty",
    "using_db",
    # Save
    "save",
    # Pipeline node staleness
    "check_combo_state",
    "check_node_state",
    "check_pathinput_node_state",
    # Logging
    "Log",
    # Batch execution
    "for_each",
    "scistack",
    "Pipeline",
    "PipelineBinding",
    "Step",
    "active_pipeline",
    "Fixed",
    "Variant",
    "AcrossVariants",
    "Keep",
    "stamp_artifact",
    "read_artifact_stamp",
    "DEFAULT_FIGURE_TEMPLATE",
    "FIGURE_PATH_PARAM",
    "FigureRecord",
    "load_figure",
    "implicit_figure_type_name",
    "is_figure_type",
    "default_output_name",
    "next_instance_name",
    "takes_argument",
    "unfilled_arguments",
    "branch_param",
    "Merge",
    "ColumnSelection",
    "constituent_from_spec",
    "constituent_key",
    "constituent_spec_from_key",
    "merge_refusals_at",
    "ColName",
    "EachOf",
    "ForEachConfig",
    "PathInput",
    "PathOutput",
    "LocationFilter",
    # Glue nodes (transient in-memory reshaping; never saved)
    "GlueSpec",
    # Standalone / DataFrame support
    "Col",
    "set_schema",
    "get_schema",
    # Filter utilities
    "all_of",
    "raw_sql",
    "schema_key",
    # Schema exclusions
    "exclude_schema",
    # Stored key orders (display only; scidb.store.key_orders)
    "KeyOrderRefused",
    "key_order",
    "key_order_for",
    "key_orders",
    "set_key_order",
    "delete_key_order",
    # Key scopes (the key values a tab's steps run within; scidb.store.key_scope)
    "KeyScopeRefused",
    "key_scope",
    "key_scopes",
    "set_key_scope",
    "within_key_scope",
    "current_records_within",
    "types_without_data",
    # What a canvas says about recorded Parameter values (scidb.store.canvas_facts)
    "within_canvas_facts",
    "with_key_scope",
    "key_scope_known_values",
    "key_chain_for",
    "assign_lanes",
    "lane_key",
    "key_order_stated_values",
    "parameter_name_refusal",
    "derived_key_name_conflicts",
    # Derived keys (scidb.store.derived_keys)
    "DerivedKeyRefused",
    "derived_key",
    "derived_keys",
    "set_derived_key",
    "set_where_key",
    "set_variable_key",
    "rename_derived_key",
    "derived_key_kind",
    "derived_key_problem",
    "derived_key_values",
    "formula_keys",
    "parse_where",
    "delete_derived_key",
    "suggest_key_orders",
    "apply_key_order_suggestion",
    "set_writer_kind",
    "include_schema",
    "list_exclusions",
    "mark_missing_expected",
    "mark_present_expected",
    # Exceptions
    "SciStackError",
    "OutputSaveError",
    "ColumnSetChangedError",
    "ColumnTypeChangedError",
    "DuplicateLocationError",
    "NotRegisteredError",
    "NotFoundError",
    "DatabaseNotConfiguredError",
    "ReservedMetadataKeyError",
    "AmbiguousVersionError",
    "AmbiguousParamError",
    "DatabaseLockedError",
    "PipelineCycleError",
    "SchemaKeyTypeError",
    "SchemaKeysMismatchError",
    "SchemaKeyTypeConflictError",
    "SchemaKeyTypeChangeError",
    "GlueError",
    "GlueRowsChangedError",
    "GlueSchemaKeysAlteredError",
    "GlueLanguageMismatchError",
    "GlueChainOrderError",
    "GlueExtraInputError",
    "GlueOutputPathError",
    "GlueUnboundParameterError",
]
