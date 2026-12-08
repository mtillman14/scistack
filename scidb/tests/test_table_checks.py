"""CHECK constraints on scidb's fixed tables refuse bad writes (plan B5).

Each CHECK is a rule the code already follows; the database now enforces it
for every writer, MATLAB included. One refused write per CHECK, plus the
legitimate shapes the writers produce staying accepted.
"""

import duckdb
import pytest

from scidb.store.sciduck import SciDuck


@pytest.fixture
def duck(tmp_path):
    d = SciDuck(tmp_path / "checks.duckdb", dataset_schema=["subject"])
    yield d
    d.close()


def _refused(duck, sql):
    with pytest.raises(duckdb.ConstraintException):
        duck.execute(sql)


_REC = "INSERT INTO _record (record_id, created_at, type, schema_id) VALUES "


@pytest.mark.parametrize("t", ["__constant__", "__pathinput__"])
def test_constant_record_has_no_schema_id(duck, t):
    _refused(duck, f"{_REC} ('r', 'now', '{t}', 3)")
    duck.execute(f"{_REC} ('r', 'now', '{t}', NULL)")  # the real shape


def test_variable_record_keeps_schema_id_and_type_nonempty(duck):
    duck.execute(f"{_REC} ('v', 'now', 'Signal', 3)")
    duck.execute(f"{_REC} ('g', 'now', 'Signal', 0)")  # generated, no keys
    _refused(duck, f"{_REC} ('e', 'now', '', 3)")


def test_invocation_output_num_not_negative(duck):
    sql = "INSERT INTO _invocation_output VALUES ('i', {}, 'r')"
    _refused(duck, sql.format(-1))
    duck.execute(sql.format(0))


def test_trash_state_and_bytes(duck):
    # Append-only (WP A9): the CHECKs live on the log behind the `_trash` view.
    sql = ("INSERT INTO _trash__log (tombstone_id, state, trash_dir, files_json, ids_json, "
           "pins_json, fingerprint, bytes, updated_at) "
           "VALUES ('t', '{}', 'd', '[]', '[]', '[]', 'f', {}, 'now')")
    _refused(duck, sql.format("bogus", 1))
    _refused(duck, sql.format("trashed", -1))
    duck.execute(sql.format("trashed", 1))


def test_key_role_vocabulary(duck):
    sql = "INSERT INTO _schema_key_role VALUES ('k', '{}', 'now', 'x')"
    _refused(duck, sql.format("bogus"))
    for role in ("crossed", "planning", "ragged"):
        duck.execute(sql.format(role))


def test_key_order_position_not_negative(duck):
    sql = ('INSERT INTO _schema_key_order__log (order_name, scope, position, "key") '
           "VALUES ('o', NULL, {}, 'k')")
    _refused(duck, sql.format(-1))
    duck.execute(sql.format(0))


def test_pin_release_reason_needs_release(duck):
    sql = ("INSERT INTO _variant_pin__log (pin_id, variable, selection_json, reason, "
           "pinned_at, released_at, release_reason) "
           "VALUES ('p', 'v', '{{}}', 'why', 'now', {}, {})")
    _refused(duck, sql.format("NULL", "'oops'"))
    duck.execute(sql.format("NULL", "NULL"))
    duck.execute(sql.format("'later'", "'done'").replace("'p'", "'p2'"))


def test_run_summary_counts_not_negative(duck):
    sql = (
        "INSERT INTO _run_summary (run_id, function_name, started_at, total, failed) "
        "VALUES ('{}', 'f', now(), {}, 0)"
    )
    _refused(duck, sql.format("a", -1))
    duck.execute(sql.format("b", 0))
