"""MATLAB's failure record has Python's shape (runs without MATLAB).

``+scifor/failure_from_mexception.m`` emits the wire shape of Python's
``scifor.failures.ComboFailure.to_dict``, so the GUI reads either language's
failures without knowing which ran. This guard parses the field names out of
the .m source and holds them to the Python keys. MATLAB no longer builds the
failure GROUPS: ``scifor.matlab_loop.assemble`` makes them from MATLAB's
records with ``FailureGroup.to_dict`` (P5 stage 3), which the group test
checks end to end. ``groups_from_wire`` is pinned on MATLAB ``jsonencode``'s
quirks.
See docs/claude/error-surfacing.md.
"""

import re
from pathlib import Path

from scifor.failures import (
    ComboFailure,
    FailureFrame,
    FailureGroup,
    groups_from_wire,
)

_MATLAB = Path(__file__).parent.parent / "src" / "scimatlab" / "matlab"


def _struct_fields(text: str, anchor: str) -> set[str]:
    """Field names of the first ``struct( ... )`` call after *anchor*."""
    start = text.index(anchor)
    body = text[start : text.index(");", start)]
    return set(re.findall(r"'([a-z_]+)', ", body))


def _python_example() -> ComboFailure:
    frame = FailureFrame(file="/p/f.py", line=3, function="f", code="", origin="user")
    return ComboFailure(
        fn_name="f", metadata={}, stage="call", exc_type="E", message="m",
        frames=(frame,), user_frame=frame, no_data=False,
    )


def test_matlab_record_fields_match_python_combo_failure():
    text = (_MATLAB / "+scifor" / "failure_from_mexception.m").read_text()
    matlab = _struct_fields(text, "failure = struct(")
    python = set(_python_example().to_dict())
    # 'combo' is MATLAB's metadata string (its metadata struct is empty).
    assert matlab - {"combo"} == python


def test_matlab_frame_fields_match_python_frame():
    text = (_MATLAB / "+scifor" / "failure_from_mexception.m").read_text()
    matlab = set(re.findall(r"'([a-z_]+)', \{\}", text))
    assert matlab == set(_python_example().frames[0].to_dict())


def test_matlab_groups_are_built_by_python():
    """A MATLAB record, as jsonencode writes it, becomes a group with exactly
    Python's group fields; MATLAB's loop defines no group builder of its own."""
    import json

    import scifor
    from scifor import matlab_loop

    text = (_MATLAB / "+scifor" / "for_each.m").read_text()
    assert "groups{k} = struct(" not in text

    scifor.set_schema([])
    desc = {"fn_name": "f", "outputs": {"kind": "default"}, "fn_nargout": 1,
            "metadata": [{"key": "s", "values": {"texts": ["1"]}}], "inputs": [], "options": {}}
    token = json.loads(matlab_loop.plan(json.dumps(desc), b"")["json"])["token"]
    frame = {"file": "/p/f.m", "line": 3, "function": "f", "code": "", "origin": "user"}
    record = {"fn_name": "f", "metadata": {}, "combo": "s=1", "stage": "call",
              "exc_type": "test:bad", "message": "m", "reason": "test:bad: m",
              "frames": frame, "user_frame": frame, "no_data": False,
              "blame": "user_code", "probable": False, "remedy": []}
    outcome = {"completed": 0, "skipped": 1, "elapsed": 0.0,
               "failures": [{"record": record, "combos": 1}]}
    try:
        out = json.loads(matlab_loop.assemble(token, json.dumps(outcome)))
    finally:
        matlab_loop.discard(token)
    (group,) = out["summary"]["failures"]
    python = set(FailureGroup(example=_python_example(), combos=["s=1"]).to_dict())
    assert set(group) == python
    assert group["combos"] == ["s=1"] and group["user_frame"]["line"] == 3


def test_groups_from_wire_undoes_jsonencode_quirks():
    # jsonencode: a 1-element struct array -> object; [] -> []; a 1-element
    # cellstr -> a bare string.
    raw = {
        "reason": "MATLAB:undefinedFunction: nope",
        "fn_name": "f",
        "exc_type": "MATLAB:undefinedFunction",
        "message": "nope",
        "no_data": False,
        "count": 2,
        "combos": "subject=1",
        "user_frame": [],
        "example": {
            "frames": {"file": "/p/f.m", "line": 4, "function": "f", "code": "", "origin": "user"},
            "user_frame": {"file": "/p/f.m", "line": 4, "function": "f", "code": "", "origin": "user"},
        },
    }
    (g,) = groups_from_wire(raw)
    assert g["combos"] == ["subject=1"]
    assert g["user_frame"] is None
    assert g["example"]["frames"][0]["line"] == 4
    assert g["example"]["user_frame"]["file"] == "/p/f.m"


def test_groups_from_wire_drops_malformed_and_reads_none():
    assert groups_from_wire(None) == []
    assert groups_from_wire([{"no": "reason"}, 3]) == []


def test_python_groups_round_trip_unchanged():
    g = FailureGroup(example=_python_example(), combos=["s=1"]).to_dict()
    (back,) = groups_from_wire([g])
    assert back["user_frame"] == g["user_frame"]
    assert back["example"]["frames"] == g["example"]["frames"]
    assert back["combos"] == ["s=1"]


def test_on_error_is_validated_by_python_in_both_matlab_parsers():
    for rel in ("+scifor/for_each.m", "+scidb/for_each.m"):
        text = (_MATLAB / rel).read_text()
        assert 'case "on_error"' in text
        assert "py.scifor.validate_on_error(opts.on_error)" in text


def test_scidb_defers_the_stop_and_rethrows_after_saving():
    text = (_MATLAB / "+scidb" / "for_each.m").read_text()
    defer = text.index("'_defer_stop'")
    save = text.index("py_result_df = py.scimatlab.bridge.for_each_save(")
    rethrow = text.index("rethrow(stop_err)")
    assert defer < save < rethrow


def test_a_python_save_error_becomes_a_run_level_group_with_its_remedy():
    """scimatlab.bridge.run_failure_group_json — what +scidb/for_each.m's
    note_run_failure adds to iteration_tally when for_each_save raises — has
    the remedy, and survives MATLAB's jsondecode -> jsonencode round trip
    (1-element arrays as bare objects, null as [])."""
    import json

    from scidb import DuplicateLocationError, OutputSaveError
    from scimatlab.bridge import run_failure_group_json

    cause = DuplicateLocationError(
        "Demo",
        [{"location": {"subject": "S1"}, "count": 2, "differing_columns": ["age"]}],
        ["subject"],
    )
    exc = OutputSaveError("load_csv", ["Demo: 2 record(s) not saved"], 0, causes=[cause])
    group = json.loads(run_failure_group_json(exc, "load_csv"))
    assert group["count"] == 1
    assert group["blame"] == "setup"
    assert group["remedy"]["kind"] == "duplicate_location"

    # What MATLAB's jsonencode writes back for a 1-element list / null.
    remedy = dict(group["remedy"])
    remedy["items"] = {**remedy["items"][0], "differing_columns": "age"}
    remedy["steps"] = [{**s, "action": [] if s["action"] is None else s["action"]} for s in remedy["steps"]]
    # A step that only explains has no action: jsonencode writes null as [].
    remedy["steps"].append({"title": "Read this", "text": "Explains only.", "action": []})
    (back,) = groups_from_wire([{**group, "remedy": remedy, "user_frame": []}])
    assert back["remedy"]["items"] == [
        {"location": "subject=S1", "count": 2, "differing_columns": ["age"]}
    ]
    # The schema step opens the Change schema keys window (since 77eca806).
    assert [s["action"] for s in back["remedy"]["steps"]] == [
        "change_schema_keys",
        "reveal_function",
        None,
    ]


def test_run_failure_group_json_ignores_non_exceptions():
    from scimatlab.bridge import run_failure_group_json

    assert run_failure_group_json("not an exception", "f") == ""


def _raise_in_user_code():
    events = {"L": 1}
    return events["seconds"]


def test_failure_json_is_the_matlab_record_shape_classified_by_python():
    """A Python exception reaching MATLAB's loop (a Python glue in
    _input_transforms) is recorded by Python: MATLAB's stack ends at the
    py. call, so classified there it read "internal" (run=c94d0f1b)."""
    import json

    from scifor import matlab_loop

    try:
        _raise_in_user_code()
    except KeyError as exc:
        exc.add_note("in glue 'g' on input 'x', given a dict with keys ['L']")
        record = json.loads(matlab_loop.failure_json(exc, "fn", "subject=1", "prepare_inputs"))

    text = (_MATLAB / "+scifor" / "failure_from_mexception.m").read_text()
    assert set(record) == _struct_fields(text, "failure = struct(")
    assert record["combo"] == "subject=1"
    assert record["stage"] == "prepare_inputs"
    assert record["exc_type"] == "KeyError"
    assert record["blame"] == "user_code"
    assert record["user_frame"]["function"] == "_raise_in_user_code"
    assert "in glue 'g' on input 'x'" in record["message"]
    # It reads back as the record MATLAB's loop sends to assemble.
    assert ComboFailure.from_dict(record).blame == "user_code"


def test_failure_json_declines_a_non_exception():
    from scifor import matlab_loop

    assert matlab_loop.failure_json("not an exception", "fn", "s=1", "call") == ""


def test_matlab_delegates_python_exceptions_to_failure_json():
    text = (_MATLAB / "+scifor" / "failure_from_mexception.m").read_text()
    assert "matlab.exception.PyException" in text
    assert "py.scifor.matlab_loop.failure_json(err.ExceptionObject" in text
