"""A group of steps read as one (a GUI submodule): each record of its end
results takes the worst state of any step inside that leads to it
(.claude/plan-submodule-step-view.md, sections 2 and 3)."""

import pytest

from scidb import BaseVariable, configure_database, for_each
from scidb.provenance import status as st
from scidb.provenance.data_view import step_view, steps_view
from scidb.provenance.step_group import Member, group_status
from scidb.store import exclusions as ex


# --- The rule, on verdicts written by hand ---------------------------------


def _places(states: dict) -> list:
    """``{"1": state}`` per subject, ``{"1/2": state}`` per subject and trial."""
    keys = ("subject", "trial", "cycle")
    return [
        st.LocationStatus(location=dict(zip(keys, at.split("/"))), state=state)
        for at, state in states.items()
    ]


def step(name, reads, makes: dict, never_ran=False) -> Member:
    outputs = []
    for variable, states in makes.items():
        locs = _places(states)
        outputs.append(st.VariableStatus(
            variable=variable, function_name=name, resolved=not never_ran, locations=locs,
            keys=list(locs[0].location) if locs else [],
        ))
    verdict = st.verdict_of(name, outputs)
    verdict.inputs = list(reads)
    return Member(ref=name, label=name, verdict=verdict)


def read(group, variable) -> dict:
    """``{place: (state shown, the step it starts at)}``"""
    out = {}
    for loc in group.variables[variable].locations:
        cause = group.cause_of(loc)
        out["/".join(loc.location.values())] = (loc.state, cause.member.ref if cause else None)
    return out


OK, OLD, BAD = st.PRESENT, st.OUTDATED, st.FAILED


def test_a_failure_two_steps_up_is_the_cause_through_finer_levels():
    """The user's case: filterXSENS failed per trial, the cycles below it are out of date."""
    g = group_status("g", [
        step("filter", ["Raw"], {"Filt": {"1/1": BAD, "1/2": OK}}),
        step("split", ["Filt"], {"Seg": {"1/1/1": OLD, "1/1/2": OLD, "1/2/1": OLD}}),
        step("norm", ["Seg"], {"Norm": {"1/1/1": OLD, "1/1/2": OLD, "1/2/1": OLD}}),
    ])
    assert g.outputs == ["Norm"]
    assert read(g, "Norm") == {"1/1/1": (BAD, "filter"), "1/1/2": (BAD, "filter"), "1/2/1": (OLD, "split")}
    assert g.verdict.state_counts == {BAD: 2, OLD: 1}
    assert [(s["ref"], s["text"].split(":")[0]) for s in g.starts_at] == [("filter", "✕ 1 failed"), ("split", "↻ 3 out of date")]
    assert [s["ref"] for s in g.to_run] == ["filter", "split", "norm"]


def test_it_looks_past_a_step_that_is_up_to_date():
    """The step above failed on its last run; its older result is still there."""
    g = group_status("g", [
        step("a", [], {"A": {"1": BAD, "2": OK}}),
        step("b", ["A"], {"B": {"1": OK, "2": OK}}),
        step("c", ["B"], {"C": {"1": OK, "2": OK}}),
    ])
    assert read(g, "C") == {"1": (BAD, "a"), "2": (OK, None)}


def test_a_coarser_step_between_widens_the_place():
    g = group_status("g", [
        step("trials", [], {"T": {"1/1": OK, "1/2": BAD, "2/1": OK}}),
        step("mean", ["T"], {"M": {"1": OK, "2": OK}}),
        step("scale", ["M"], {"S": {"1/1": OK, "2/1": OK}}),
    ])
    assert read(g, "S") == {"1/1": (BAD, "trials"), "2/1": (OK, None)}


def test_a_loader_without_a_file_explains_only_what_is_not_there():
    loader = step("load", [], {"Raw": {"1": st.MISSING_INPUT, "2": st.MISSING_INPUT, "3": st.MISSING}})
    g = group_status("g", [
        loader,
        step("use", ["Raw"], {"Out": {"1": BAD, "2": OLD, "3": st.MISSING_INPUT}}),
    ])
    assert read(g, "Out") == {"1": (BAD, "use"), "2": (OLD, "use"), "3": (st.MISSING_INPUT, "load")}
    # A loader with nothing to load is not something to start at by itself.
    alone = group_status("g", [loader, step("use", ["Raw"], {"Out": {"1": OK, "2": OK, "3": OK}})])
    assert alone.starts_at == []
    assert alone.to_run == []


def test_excluded_places_are_neither_blamed_nor_looked_past():
    g = group_status("g", [
        step("a", [], {"A": {"1": BAD}}),
        step("b", ["A"], {"B": {"1": st.EXCLUDED}}),
        step("c", ["B"], {"C": {"1": OK, "2": st.EXCLUDED}}),
    ])
    assert read(g, "C") == {"1": (OK, None), "2": (st.EXCLUDED, None)}


def test_two_steps_make_one_variable():
    g = group_status("g", [
        step("a1", [], {"A": {"1": OK}}),
        step("a2", [], {"A": {"1": BAD, "2": OK}}),
        step("b", ["A"], {"B": {"1": OK, "2": OK}}),
    ])
    assert read(g, "B") == {"1": (BAD, "a2"), "2": (OK, None)}
    assert read(g, "A") == {"1": (BAD, "a2"), "2": (OK, None)}


def test_a_variable_used_inside_can_also_leave():
    members = [step("a", [], {"A": {"1": OLD}}), step("b", ["A"], {"B": {"1": OLD}})]
    assert group_status("g", members).outputs == ["B"]
    g = group_status("g", members, ["A", "B", "NotMadeHere"])
    assert g.outputs == ["A", "B"]
    assert g.verdict.state_counts == {OLD: 1}  # one place, not one per output


def test_a_side_step_and_a_step_that_never_ran_are_named():
    g = group_status("g", [
        step("a", [], {"A": {"1": OK}}),
        step("plot_a", ["A"], {"Fig": {"1": BAD}}),
        step("later", ["A"], {"L": {}}, never_ran=True),
        step("after", ["L"], {"Z": {"1": st.MISSING_INPUT}}),
        step("b", ["A"], {"B": {"1": OK}}),
    ], ["B", "Z"])
    assert read(g, "Z") == {"1": (st.MISSING_INPUT, "later")}
    assert [s["ref"] for s in g.starts_at] == ["plot_a", "later"]
    assert g.verdict.needs_running


def test_a_loop_of_steps_ends():
    g = group_status("g", [step("a", ["B"], {"A": {"1": OLD}}), step("b", ["A"], {"B": {"1": BAD}})])
    assert read(g, "A") == {"1": (BAD, "b")}


# --- On a database: uneven data, one change at a time ----------------------


class SgRaw(BaseVariable):
    schema_version = 1


class SgSide(BaseVariable):
    schema_version = 1


class SgMid(BaseVariable):
    schema_version = 1


class SgFar(BaseVariable):
    schema_version = 1


FAIL = set()


def sg_mid(x):
    if x in FAIL:
        raise ValueError("bad trial")
    return x * 2


def sg_far(m, s):
    return m + s


@pytest.fixture
def db(tmp_path):
    from scidb.provenance.state import clear_discovery_cache

    FAIL.clear()
    clear_discovery_cache()
    db = configure_database(tmp_path / "g.duckdb", ["subject", "trial"])
    for subject, trial in (("1", "1"), ("1", "2"), ("2", "1")):
        SgRaw.save(float(int(subject) * 10 + int(trial)), subject=subject, trial=trial)
    for subject in ("1", "2"):
        SgSide.save(1.0, subject=subject)
    mid()
    far()
    yield db
    db.close()
    clear_discovery_cache()


def mid():
    for_each(sg_mid, {"x": SgRaw}, [SgMid], subject=[], trial=[])


def far():
    for_each(sg_far, {"m": SgMid, "s": SgSide}, [SgFar], subject=[], trial=[])


def _members(db):
    return [
        Member("n1", "sg_mid", st.step_status(db, sg_mid, [SgMid])),
        Member("n2", "sg_far", st.step_status(db, sg_far, [SgFar])),
    ]


def _view(db):
    view = steps_view(db, "sub", _members(db), outputs=["SgFar"])
    return view, {c["variable"]: c for c in view["columns"]}


def _far(db):
    _v, columns = _view(db)
    return {k: (c["state"], (c.get("cause") or {}).get("ref")) for k, c in columns["SgFar"]["cells"].items()}


ALL_OK = {f"subject={s}|trial={t}": (OK, None) for s, t in (("1", "1"), ("1", "2"), ("2", "1"))}
#: Subject 2 has no trial 2: not computed, whatever else happens.
ALL_OK["subject=2|trial=2"] = (st.MISSING_INPUT, "n1")


def test_run_change_run(db):
    assert _far(db) == ALL_OK
    at = "subject=1|trial=2"

    SgRaw.save(77.0, subject="1", trial="2")
    assert _far(db) == {**ALL_OK, at: (OLD, "n1")}
    FAIL.add(77.0)
    mid()
    assert _far(db) == {**ALL_OK, at: (BAD, "n1")}
    far()  # nothing to read there, or the older result
    assert _far(db)[at][1] == "n1"
    FAIL.clear()
    mid()
    assert _far(db) == {**ALL_OK, at: (OLD, "n2")}
    far()
    assert _far(db) == ALL_OK

    SgSide.save(5.0, subject="2")  # coarser, and made outside
    assert _far(db) == {**ALL_OK, "subject=2|trial=1": (OLD, "n2")}
    far()
    ex.exclude_schema("test", db=db, subject="2", trial="1")
    assert _far(db) == {**ALL_OK, "subject=2|trial=1": (st.EXCLUDED, None)}


def test_the_table_is_the_steps_own_tables_when_all_is_well(db):
    view, columns = _view(db)
    assert {v: c["role"] for v, c in columns.items()} == {
        "SgRaw": "input", "SgSide": "input", "SgFar": "output", "SgMid": "inside",
    }
    for m in _members(db):
        for own in step_view(db, m.verdict)["columns"]:
            both = columns[own["variable"]]
            states = {k: c["state"] for k, c in both["cells"].items()}
            assert states == {k: c["state"] for k, c in own["cells"].items()}, own["variable"]
    assert view["group"]["state_counts"] == {OK: 3, st.MISSING_INPUT: 1}
    assert view["group"]["standing"][0] == {"state": OK, "text": "3 of 4 up to date"}
    assert view["group"]["to_run"] == []


def test_a_bad_cell_says_both_where_it_starts_and_what_is_here(db):
    FAIL.add(12.0)
    SgRaw.save(12.5, subject="1", trial="2")
    FAIL.add(12.5)
    mid()
    view, columns = _view(db)
    cell = columns["SgFar"]["cells"]["subject=1|trial=2"]
    assert cell["detail"].startswith("Starts at sg_mid: ✕ ")
    assert "Here: ↻" in cell["detail"] or "Here: ✓" in cell["detail"]
    assert cell["cause"] == {"ref": "n1", "label": "sg_mid", "state": BAD, "glyph": "✕"}
    # The bar is the table's own cells, counted.
    states = [c["state"] for c in columns["SgFar"]["cells"].values()]
    assert view["group"]["state_counts"] == {s: states.count(s) for s in dict.fromkeys(states)}
