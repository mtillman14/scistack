"""Stage 1a of the schema location picker: ``scidb.provenance.locations.location_states``.

Companion doc: ``docs/claude/schema-location-status.md``. Plan:
``.claude/plan-schema-location-picker.md``.

The correctness anchor here is :class:`TestAgreesWithCheckComboState` — the new
batch primitive must agree, location for location, with the existing
one-combo-at-a-time :func:`scidb.provenance.state.check_combo_state`. If the two ever
disagree on a non-excluded location, one of them is wrong and this test says so
before a colour reaches a user.

Fixture (schema keys subject/trial), for ``LocFilt``::

    (S01, t1)  green   — computed, nothing upstream moved
    (S01, t2)  amber   — LocRaw re-saved after LocFilt was computed
    (S01, t3)  red     — LocRaw exists, bandpass never run there
    (S02, t1)  grey    — deliberately excluded, with a reason
    (S02, t2)  green
    (S02, t3)  red     — S01 has a t3, so S02 should too (key roles: crossed)
"""

import numpy as np
import pytest
from scidb.provenance.locations import intersect_location_states, location_states
from scidb.provenance.state import check_combo_state, check_node_state, check_pathinput_node_state

from scidb import BaseVariable, configure_database, for_each, scistack


def _behind(duck, rids):
    """``{record_id: is it behind its inputs?}``."""
    from scidb.provenance.changed_inputs import replaced_inputs_behind

    return {r: bool(c) for r, c in replaced_inputs_behind(duck, rids).items()}


SCHEMA_KEYS = ["subject", "trial"]


class LocRaw(BaseVariable):
    schema_version = 1


class LocFilt(BaseVariable):
    schema_version = 1


class LocLoaded(BaseVariable):
    schema_version = 1


def loc_bandpass(signal, low_hz):
    return signal * low_hz


@scistack
def loc_import(filepath):
    with open(filepath) as fh:
        return float(fh.read().strip())


def _state_of(tree, **keys):
    """The leaf state at one location, by walking the tree the way a UI would."""
    node = None
    children = tree.roots
    for key in tree.schema_keys:
        if key not in keys:
            break
        node = next(
            (n for n in children if n.key == key and n.value == str(keys[key])), None
        )
        if node is None:
            return None
        children = node.children
    return node.state if node else None


def _node_at(tree, **keys):
    node = None
    children = tree.roots
    for key in tree.schema_keys:
        if key not in keys:
            break
        node = next(
            (n for n in children if n.key == key and n.value == str(keys[key])), None
        )
        if node is None:
            return None
        children = node.children
    return node


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


def build_states_db(db_path):
    from scidb.store.exclusions import exclude_schema

    db = configure_database(db_path, SCHEMA_KEYS)
    for subject, trial in [("S01", "t1"), ("S01", "t2"), ("S02", "t1"), ("S02", "t2")]:
        LocRaw.save(np.array([1.0, 2.0]), subject=subject, trial=trial)

    for_each(
        loc_bandpass,
        {"signal": LocRaw, "low_hz": 20},
        [LocFilt],
        subject=["S01", "S02"],
        trial=["t1", "t2"],
    )

    # amber: an input re-saved after its consumer was computed.
    LocRaw.save(np.array([7.0, 8.0]), subject="S01", trial="t2")
    # red: input data that bandpass has never been run over.
    LocRaw.save(np.array([9.0, 9.0]), subject="S01", trial="t3")
    # grey: a deliberate exclusion, which must leave both counts alone.
    exclude_schema("sensor fell off", subject="S02", trial="t1")
    return db


@pytest.fixture
def states_db(tmp_path):
    db = build_states_db(tmp_path / "loc_states.duckdb")
    yield db
    db.close()


@pytest.fixture
def loader_db(tmp_path):
    """A PathInput-only loader run over only *some* of the files on disk.

    This is the shape ``.claude/plan-pathinput-loader-staleness-gap.md``
    describes: ``check_node_state`` reads green because expected == realized by
    construction, while three files exist and only two were loaded.
    """
    from scifor import PathInput

    root = tmp_path / "data"
    for subject, trial, value in [
        ("S01", "t1", 1.5),
        ("S01", "t2", 2.5),
        ("S02", "t1", 3.5),
    ]:
        d = root / f"sub{subject}"
        d.mkdir(parents=True, exist_ok=True)
        (d / f"{trial}.txt").write_text(str(value))

    db = configure_database(tmp_path / "loc_loader.duckdb", SCHEMA_KEYS)
    path_input = PathInput("sub{subject}/{trial}.txt", root_folder=str(root), name="sub{subject}/{trial}.txt")
    for_each(
        loc_import,
        {"filepath": path_input},
        [LocLoaded],
        subject=["S01"],  # S02's file is on disk and never loaded
        trial=["t1", "t2"],
    )
    yield db, path_input
    db.close()


@pytest.fixture
def variant_db(tmp_path):
    db = configure_database(tmp_path / "loc_variant.duckdb", SCHEMA_KEYS)
    LocRaw.save(np.array([1.0]), subject="S01", trial="t1")
    LocRaw.save(np.array([2.0]), subject="S02", trial="t1")
    for_each(
        loc_bandpass,
        {"signal": LocRaw, "low_hz": 20},
        [LocFilt],
        subject=["S01", "S02"],
        trial=["t1"],
    )
    # The second variant exists at S01 only — the asymmetry is the point.
    for_each(
        loc_bandpass,
        {"signal": LocRaw, "low_hz": 50},
        [LocFilt],
        subject=["S01"],
        trial=["t1"],
    )
    yield db
    db.close()


# ---------------------------------------------------------------------------
# The four states
# ---------------------------------------------------------------------------


class TestFourStates:
    def test_each_state_lands_where_the_fixture_put_it(self, states_db):
        tree = location_states(LocFilt, db=states_db)
        assert _state_of(tree, subject="S01", trial="t1") == "green"
        assert _state_of(tree, subject="S01", trial="t2") == "amber"
        assert _state_of(tree, subject="S01", trial="t3") == "red"
        assert _state_of(tree, subject="S02", trial="t1") == "grey"
        assert _state_of(tree, subject="S02", trial="t2") == "green"

    def test_header_counts_exclude_grey(self, states_db):
        tree = location_states(LocFilt, db=states_db)
        assert tree.counts == {"green": 2, "amber": 1, "red": 2, "grey": 1}
        assert tree.total == 5  # grey is in neither the numerator nor denominator
        assert tree.green == 2
        assert tree.verdict == "red"

    def test_rollup_takes_the_worst_state_beneath(self, states_db):
        from scidb.store.exclusions import exclude_schema

        tree = location_states(LocFilt, db=states_db)
        s01 = _node_at(tree, subject="S01")
        assert s01.state == "red"  # worst of green/amber/red
        assert s01.counts == {"green": 1, "amber": 1, "red": 1, "grey": 0}
        s02 = _node_at(tree, subject="S02")
        assert s02.state == "red"  # t3 is missing
        assert s02.counts == {"green": 1, "amber": 0, "red": 1, "grey": 1}
        exclude_schema("never recorded", subject="S02", trial="t3")
        s02 = _node_at(location_states(LocFilt, db=states_db), subject="S02")
        assert s02.state == "green"  # the grey children do not spoil it

    def test_top_level_starts_with_one_node_per_first_key(self, states_db):
        tree = location_states(LocFilt, db=states_db)
        assert [(n.key, n.value) for n in tree.roots] == [
            ("subject", "S01"),
            ("subject", "S02"),
        ]
        assert all(n.key == "trial" for n in tree.roots[0].children)

    def test_leaves_carry_the_record_that_would_be_plotted(self, states_db):
        tree = location_states(LocFilt, db=states_db)
        green = _node_at(tree, subject="S01", trial="t1")
        assert green.is_leaf and green.record_id and green.schema_id is not None
        red = _node_at(tree, subject="S01", trial="t3")
        assert red.is_leaf and red.record_id is None

    def test_a_node_with_only_grey_beneath_it_is_grey_not_green(self, states_db):
        from scidb.store.exclusions import exclude_schema

        exclude_schema("whole subject withdrawn", subject="S02")
        tree = location_states(LocFilt, db=states_db)
        s02 = _node_at(tree, subject="S02")
        assert s02.state == "grey"
        assert s02.counts == {"green": 0, "amber": 0, "red": 0, "grey": 3}

    def test_verdict_is_green_only_when_everything_that_counts_is(self, states_db):
        from scidb.store.exclusions import exclude_schema

        tree = location_states(LocRaw, db=states_db)
        # LocRaw is saved by hand: nothing can be stale, but S02/t3 is missing.
        assert (tree.counts["amber"], tree.counts["red"]) == (0, 1)
        assert tree.verdict == "red"
        assert any("not made by a step" in note for note in tree.notes)
        exclude_schema("never recorded", subject="S02", trial="t3")
        assert location_states(LocRaw, db=states_db).verdict == "green"


class TestAgreesWithCheckComboState:
    """The anchor: the batch primitive and the per-combo API must not diverge."""

    _MAP = {"up_to_date": "green", "stale": "amber", "missing": "red"}

    def test_location_for_location(self, states_db):
        tree = location_states(LocFilt, db=states_db)
        checked = 0
        for subject in ("S01", "S02"):
            for trial in ("t1", "t2", "t3"):
                ours = _state_of(tree, subject=subject, trial=trial)
                if ours is None or ours == "grey":
                    continue  # excluded: check_combo_state has no notion of it
                theirs = check_combo_state(
                    loc_bandpass,
                    [LocFilt],
                    {"subject": subject, "trial": trial},
                    db=states_db,
                )
                assert ours == self._MAP[theirs], (
                    f"{subject}/{trial}: location_states says {ours!r}, "
                    f"check_combo_state says {theirs!r}"
                )
                checked += 1
        assert checked == 5

    def test_excluded_is_the_only_permitted_divergence(self, states_db):
        tree = location_states(LocFilt, db=states_db)
        assert _state_of(tree, subject="S02", trial="t1") == "grey"
        # check_combo_state knows nothing about exclusions and still sees a
        # perfectly good record there. That asymmetry is deliberate.
        assert (
            check_combo_state(
                loc_bandpass,
                [LocFilt],
                {"subject": "S02", "trial": "t1"},
                db=states_db,
            )
            == "up_to_date"
        )


class TestBatchHelpersMatchPerRecord:
    def test_variant_keys_name_function_constants_and_locations(self, variant_db):
        """THE variant key (one rule since 2026-11-01): producing function
        name, accumulated constants, consumed input locations."""
        from scidb.provenance import query as pq

        rids = [
            row[0]
            for row in variant_db._duck.fetchall(
                "SELECT record_id FROM _record WHERE type = ?", ["LocFilt"]
            )
        ]
        assert rids
        batch = pq.variant_keys_batch(variant_db._duck, rids)
        for rid in rids:
            key = batch[rid]
            assert key != pq.RAW_VARIANT and len(key) == 3
            assert isinstance(key[0], str) and isinstance(key[2], tuple)
        assert len(set(batch.values())) >= 2, "constant variants must differ"

    def test_the_batch_matches_per_record(self, states_db):
        from scidb.provenance.state import _has_superseded_ancestor

        rids = [
            row[0]
            for row in states_db._duck.fetchall(
                "SELECT record_id FROM _record WHERE type = ?", ["LocFilt"]
            )
        ]
        assert rids
        batch = _behind(states_db._duck, rids)
        assert any(batch.values()), "fixture must contain at least one amber"
        for rid in rids:
            assert batch[rid] == _has_superseded_ancestor(states_db, rid, rid)


# ---------------------------------------------------------------------------
# The partial-loader hole (.claude/plan-pathinput-loader-staleness-gap.md)
# ---------------------------------------------------------------------------


class TestPathInputLoaderDenominator:
    def test_unloaded_file_reads_red_here(self, loader_db):
        db, _path_input = loader_db
        tree = location_states(LocLoaded, db=db)
        assert _state_of(tree, subject="S01", trial="t1") == "green"
        assert _state_of(tree, subject="S01", trial="t2") == "green"
        # On disk, never loaded — invisible to every other surface in the system.
        assert _state_of(tree, subject="S02", trial="t1") == "red"
        assert tree.counts == {"green": 2, "amber": 0, "red": 1, "grey": 0}
        assert tree.verdict == "red"

    def test_the_graph_alone_still_cannot_see_the_shortfall(self, loader_db):
        """The gap is in the GRAPH, and that has not changed — nor could it.

        Expected == realized for an inputless function, so the invocation-
        membership answer says green no matter how many files went unloaded.
        Stage 1c did not fix that; it asked the filesystem a second question
        beside it (``state._discovery_gate``). Pinning the graph's own answer
        keeps the two distinguishable: if this ever goes red, the expected set
        grew a live source and the gate may no longer be needed.
        """
        from scidb.provenance import query as pq
        from scidb.run.foreach_config import function_hash_for

        db, _path_input = loader_db
        fn_hash = function_hash_for(loc_import)
        expected = pq.expected_invocations_for_function(db, "loc_import", fn_hash)
        present = pq.present_invocation_schema_pairs(
            db._duck, {inv for inv, _sid in expected}
        )

        assert expected, "the loader has run, so it has realized invocations"
        assert not (expected - present), "the graph cannot see the unloaded file"

    def test_matches_the_discovery_check_it_is_built_on(self, loader_db):
        db, path_input = loader_db
        res = check_pathinput_node_state(
            loc_import, [LocLoaded], {"filepath": path_input}, db=db
        )
        assert res["state"] == "red"
        assert res["counts"]["missing"] == 1
        tree = location_states(LocLoaded, db=db)
        assert tree.counts["red"] == res["counts"]["missing"]
        assert tree.counts["green"] == res["counts"]["up_to_date"]


# ---------------------------------------------------------------------------
# Variant scoping
# ---------------------------------------------------------------------------


class TestVariantScoping:
    def test_unscoped_sees_every_variant(self, variant_db):
        tree = location_states(LocFilt, db=variant_db)
        assert _state_of(tree, subject="S01", trial="t1") == "green"
        # Data is here, but low_hz=50 has not run here: run again.
        assert _state_of(tree, subject="S02", trial="t1") == "amber"

    def test_a_variant_that_only_ran_somewhere_reds_the_rest(self, variant_db):
        tree = location_states(
            LocFilt, variant={"loc_bandpass.low_hz": 50}, db=variant_db
        )
        assert _state_of(tree, subject="S01", trial="t1") == "green"
        # S02 never ran low_hz=50 — expected there, absent for THIS variant.
        assert _state_of(tree, subject="S02", trial="t1") == "red"
        assert tree.variant == {"loc_bandpass.low_hz": 50}

    def test_the_other_variant_is_symmetric(self, variant_db):
        tree = location_states(
            LocFilt, variant={"loc_bandpass.low_hz": 20}, db=variant_db
        )
        assert _state_of(tree, subject="S01", trial="t1") == "green"
        assert _state_of(tree, subject="S02", trial="t1") == "green"
        assert tree.verdict == "green"

    def test_a_variant_matching_nothing_is_all_red_not_empty(self, variant_db):
        tree = location_states(
            LocFilt, variant={"loc_bandpass.low_hz": 999}, db=variant_db
        )
        assert tree.counts["green"] == 0
        assert tree.counts["red"] == tree.total
        assert tree.total > 0, "the expected set must survive an unmatched variant"


# ---------------------------------------------------------------------------
# Stage 2: the Inspector facade, the renderer, and the CLI
# ---------------------------------------------------------------------------


@pytest.fixture
def states_path(tmp_path):
    """The same fixture, closed — the CLI opens its own connection."""
    path = tmp_path / "loc_cli.duckdb"
    build_states_db(path).close()
    return path


class TestInspectorFacade:
    def test_it_shapes_rather_than_recomputes(self, states_db):
        from scidb.inspect import Inspector

        facade = Inspector(states_db).locations("LocFilt")
        direct = location_states(LocFilt, db=states_db)

        assert facade.to_dict() == direct.to_dict()

    def test_accepts_a_class_as_well_as_a_name(self, states_db):
        from scidb.inspect import Inspector

        insp = Inspector(states_db)

        assert insp.locations(LocFilt).to_dict() == insp.locations("LocFilt").to_dict()

    def test_unknown_type_raises(self, states_db):
        from scidb import NotFoundError
        from scidb.inspect import Inspector

        with pytest.raises(NotFoundError, match="NoSuchVariable"):
            Inspector(states_db).locations("NoSuchVariable")

    def test_problems_only_prunes_but_keeps_the_denominator(self, states_db):
        from scidb.inspect import Inspector

        tree = Inspector(states_db).locations("LocFilt", problems_only=True)

        assert [n.value for n in tree.roots] == ["S01", "S02"]
        # Healthy and excluded locations go: S02 keeps only its missing t3.
        assert [n.value for n in tree.roots[1].children] == ["t3"]
        # ...and the counts are NOT recomputed: 1 of S01's 3 is still green.
        assert tree.roots[0].counts == {"green": 1, "amber": 1, "red": 1, "grey": 0}
        assert tree.counts == {"green": 2, "amber": 1, "red": 2, "grey": 1}
        assert {n.value for n in tree.roots[0].children} == {"t2", "t3"}

    def test_problems_only_on_a_clean_variable_is_empty(self, states_db):
        from scidb.inspect import Inspector
        from scidb.store.exclusions import exclude_schema

        exclude_schema("never recorded", subject="S02", trial="t3")
        tree = Inspector(states_db).locations("LocRaw", problems_only=True)

        assert tree.roots == []
        assert tree.verdict == "green"  # the counts still describe the whole tree

    def test_variant_reaches_through(self, variant_db):
        from scidb.inspect import Inspector

        tree = Inspector(variant_db).locations(
            "LocFilt", variant={"loc_bandpass.low_hz": 50}
        )

        assert tree.variant == {"loc_bandpass.low_hz": 50}
        assert _state_of(tree, subject="S02", trial="t1") == "red"


class TestSerialization:
    def test_to_dict_carries_the_derived_header_numbers(self, states_db):
        """``asdict`` would drop them — they are properties on purpose."""
        import dataclasses

        tree = location_states(LocFilt, db=states_db)
        payload = tree.to_dict()

        assert payload["total"] == 5
        assert "basis" not in payload
        assert payload["green"] == 2
        assert payload["verdict"] == "red"
        assert "total" not in dataclasses.asdict(tree)

    def test_the_whole_tree_is_json_serializable(self, states_db):
        import json

        payload = location_states(LocFilt, db=states_db).to_dict()

        restored = json.loads(json.dumps(payload))
        assert restored["roots"][0]["path"] == [["subject", "S01"]]


class TestRenderer:
    def test_header_and_marks(self, states_db):
        from scidb.inspect import render

        text = render.render_location_tree(location_states(LocFilt, db=states_db))

        assert "LocFilt: 2/5 locations green" in text
        assert "1 amber, 2 red, 1 excluded" in text
        assert "subject=S01" in text and "trial=t3" in text

    def test_counts_appear_on_parents_not_leaves(self, states_db):
        from scidb.inspect import render

        lines = render.render_location_tree(
            location_states(LocFilt, db=states_db)
        ).splitlines()
        subject_line = next(line for line in lines if "subject=S01" in line)
        trial_line = next(line for line in lines if "trial=t1" in line)

        assert "1/3" in subject_line  # 1 green of 3 that count
        assert "/" not in trial_line  # a leaf is always 1/1 or 0/1

    def test_excluded_leaves_say_so(self, states_db):
        """Grey has to be legible as a decision, not read as a failure."""
        from scidb.inspect import render

        style = render.ASCII_STYLE
        lines = render.render_location_tree(
            location_states(LocFilt, db=states_db), style=style
        ).splitlines()
        excluded = [line for line in lines if "(not counted)" in line]

        assert len(excluded) == 1
        assert "trial=t1" in excluded[0]
        assert style.loc_mark_grey in excluded[0]

    def test_ascii_style_uses_no_unicode(self, states_db):
        from scidb.inspect import render

        text = render.render_location_tree(
            location_states(LocFilt, db=states_db), style=render.ASCII_STYLE
        )

        assert text.isascii()

    def test_depth_caps_the_output(self, states_db):
        from scidb.inspect import render

        text = render.render_location_tree(
            location_states(LocFilt, db=states_db),
            style=render.ASCII_STYLE,
            depth=1,
        )

        assert "subject=S01" in text
        rows = [line for line in text.splitlines() if not line.lstrip().startswith("!")]
        assert not any("trial=" in line for line in rows)  # a trial-level study is thousands of lines
        assert text.count("... +3 deeper") == 2  # t1, t2, t3 under each subject

    def test_notes_are_shown_beside_the_count(self, states_db):
        from scidb.inspect import render

        text = render.render_location_tree(location_states(LocRaw, db=states_db))

        assert "! " in text
        assert "not made by a step" in text


class TestCli:
    def test_json_payload(self, states_path, capsys):
        payload = run_locations_json(capsys, states_path, ["LocFilt", "--json"])

        assert payload["variable"] == "LocFilt"
        assert (payload["green"], payload["total"]) == (2, 5)
        assert payload["verdict"] == "red"

    def test_problems_flag(self, states_path, capsys):
        payload = run_locations_json(
            capsys, states_path, ["LocFilt", "--problems", "--json"]
        )

        assert [r["value"] for r in payload["roots"]] == ["S01", "S02"]

    def test_variant_flag_literal_evals_values(self, states_path, capsys):
        """``low_hz=20`` must match the stored int, not the string."""
        payload = run_locations_json(
            capsys, states_path, ["LocFilt", "--variant", "loc_bandpass.low_hz=20", "--json"]
        )

        assert payload["variant"] == {"loc_bandpass.low_hz": 20}
        assert payload["green"] == 2  # the same records; there is only one variant

    def test_a_location_argument_is_refused(self, states_path):
        """`scidb locations X subject=01` never narrowed the list, only a
        file search that is gone; refused rather than ignored."""
        from scidb.inspect.cli import main

        with pytest.raises(SystemExit):
            main(["--db", str(states_path), "locations", "LocFilt", "subject=S01"])

    def test_human_render_smoke(self, states_path, capsys):
        from scidb.inspect.cli import main

        assert main(["--db", str(states_path), "locations", "LocFilt"]) == 0
        assert "locations green" in capsys.readouterr().out

    def test_unknown_type_is_a_clean_failure(self, states_path, capsys):
        from scidb.inspect.cli import main

        assert main(["--db", str(states_path), "locations", "Nope"]) != 0


def run_locations_json(capsys, db_path, argv):
    import json as _json

    from scidb.inspect.cli import main

    rc = main(["--db", str(db_path), "locations", *argv])
    out = capsys.readouterr().out
    assert rc == 0, out
    return _json.loads(out)


# ---------------------------------------------------------------------------
# Stage 1c: the canvas badge now consults discovery too
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _clear_discovery_cache():
    """The gate caches filesystem walks for a few seconds; tests must not
    inherit one another's."""
    from scidb.provenance.state import clear_discovery_cache

    clear_discovery_cache()
    yield
    clear_discovery_cache()


class TestDiscoveryGate:
    """`.claude/plan-pathinput-loader-staleness-gap.md`, closed.

    The scenario the gap doc describes: a loader runs over some files, more
    files exist, and the node reads green because expected == realized by
    construction. It now reads red.
    """

    def test_an_unloaded_file_now_reds_the_node(self, loader_db):
        db, _path_input = loader_db

        node = check_node_state(loc_import, [LocLoaded], db=db)

        assert node["state"] == "red"
        assert node["counts"]["missing"] == 1
        missing = [c["schema_combo"] for c in node["combos"] if c["state"] == "missing"]
        assert missing == [{"subject": "S02", "trial": "t1"}]

    def test_the_canvas_and_the_picker_now_agree(self, loader_db):
        """The whole point of using one rule: a red badge and a red row are the
        same fact, not two estimates of it."""
        db, _path_input = loader_db

        node = check_node_state(loc_import, [LocLoaded], db=db)
        tree = location_states(LocLoaded, db=db)

        assert node["state"] == "red"
        assert tree.verdict == "red"
        assert node["counts"]["missing"] == tree.counts["red"]

    def test_a_fully_loaded_loader_stays_green(self, tmp_path):
        from scifor import PathInput

        root = tmp_path / "data"
        (root / "subS01").mkdir(parents=True)
        (root / "subS01" / "t1.txt").write_text("1.0")

        db = configure_database(tmp_path / "full.duckdb", SCHEMA_KEYS)
        try:
            path_input = PathInput("sub{subject}/{trial}.txt", root_folder=str(root), name="sub{subject}/{trial}.txt")
            for_each(
                loc_import,
                {"filepath": path_input},
                [LocLoaded],
                subject=["S01"],
                trial=["t1"],
            )
            assert check_node_state(loc_import, [LocLoaded], db=db)["state"] == "green"
        finally:
            db.close()

    def test_excluding_the_unwanted_file_returns_the_node_to_green(self, loader_db):
        """The escape hatch, and the only one.

        Pure discovery means a file you never intend to load would read red
        forever. There is no recorded grid to consult, so the answer is an
        exclusion — which forces the user to write down WHY, and which the
        picker already subtracts from its denominator.
        """
        from scidb.store.exclusions import exclude_schema
        from scidb.provenance.state import clear_discovery_cache

        db, _path_input = loader_db
        assert check_node_state(loc_import, [LocLoaded], db=db)["state"] == "red"

        exclude_schema("pilot subject, not part of the study", subject="S02", trial="t1")
        clear_discovery_cache()

        assert check_node_state(loc_import, [LocLoaded], db=db)["state"] == "green"

    def test_a_variable_input_function_is_untouched(self, states_db):
        """The gate is for inputless functions only. A normal node's state must
        not change because this landed."""
        node = check_node_state(loc_bandpass, [LocFilt], db=states_db)

        assert node["state"] == "red"  # (S01,t3) has input data, never run
        assert all(
            "subject" in c["schema_combo"] for c in node["combos"]
        ), "the gate must not have injected anything here"


class TestDiscoveryCredibilityGuard:
    """The guard that keeps a broken path from reddening a whole study.

    A `root_folder` written with Windows separators and read on POSIX
    (project_windows_config_paths), an unmounted drive, a moved data root: the
    walk finds nothing. Reporting "every location is missing" would be far
    worse than the stale green this stage fixes, so the gate stands down.
    """

    def test_an_unreachable_data_root_does_not_red_the_node(self, loader_db, tmp_path):
        import shutil

        from scidb.provenance.state import clear_discovery_cache

        db, path_input = loader_db
        # The loader has realized locations; now the data disappears.
        shutil.rmtree(path_input.root_folder)
        clear_discovery_cache()

        node = check_node_state(loc_import, [LocLoaded], db=db)

        assert node["state"] == "green", (
            "discovery finding nothing means it could not run, not that every "
            "location vanished"
        )

    def test_a_genuinely_never_run_loader_is_still_red(self, tmp_path):
        """The guard must not swallow the real never-run case: there, the node
        is red from the graph alone and the gate is irrelevant."""
        from scifor import PathInput

        db = configure_database(tmp_path / "neverrun.duckdb", SCHEMA_KEYS)
        try:
            LocRaw.save(np.array([1.0]), subject="S01", trial="t1")
            path_input = PathInput("nothing/{subject}.txt", root_folder=str(tmp_path), name="nothing/{subject}.txt")
            node = check_node_state(
                loc_import, [LocLoaded], {"filepath": path_input}, db=db
            )
            assert node["state"] == "red"
        finally:
            db.close()


class TestDiscoveryCache:
    def test_a_second_call_does_not_walk_the_filesystem_again(self, loader_db):
        """`check_node_state` runs on every canvas refresh, and a refresh comes
        in bursts. The walk is the one thing here that is not a DB query."""
        from scidb.provenance import state as state_mod

        db, path_input = loader_db
        calls = {"n": 0}
        original = type(path_input).discover

        def counting(self):
            calls["n"] += 1
            return original(self)

        type(path_input).discover = counting
        try:
            check_node_state(loc_import, [LocLoaded], db=db)
            first = calls["n"]
            assert first >= 1
            check_node_state(loc_import, [LocLoaded], db=db)
            assert calls["n"] == first, "the second refresh reused the cached walk"

            state_mod.clear_discovery_cache()
            check_node_state(loc_import, [LocLoaded], db=db)
            assert calls["n"] > first, "clearing the cache walks again"
        finally:
            type(path_input).discover = original


# ---------------------------------------------------------------------------
# location_states shares the discovery cache with the canvas badge
# ---------------------------------------------------------------------------


from scidb.provenance import state as state_mod  # noqa: E402


class TestLocationStatesReusesTheDiscoveryWalk:
    """A re-open of Schema Key Locations must not re-walk an unchanged share.

    On 2026-09-13 the second open, ~70 s after a 2 s success, re-walked the
    same UNC share and blocked for minutes with the log simply stopping between
    two database queries (.claude/plot-at-scale-plan.md §9). The walk's result
    now lives in the SAME TTL cache the canvas badge uses, so the two surfaces
    cannot drift on when a walk is fresh.
    """

    @staticmethod
    def _count_walks(path_input):
        calls = {"n": 0}
        original = type(path_input).discover

        def counting(self):
            calls["n"] += 1
            return original(self)

        type(path_input).discover = counting
        return calls, original

    def test_second_call_within_ttl_does_not_walk(self, loader_db):
        db, path_input = loader_db
        calls, original = self._count_walks(path_input)
        try:
            first_tree = location_states(LocLoaded, db=db)
            walked = calls["n"]
            assert walked >= 1, "the first call must actually walk"

            second_tree = location_states(LocLoaded, db=db)
            assert calls["n"] == walked, "the second call re-walked the filesystem"
            # Same answer from the cache as from the walk.
            assert second_tree.total == first_tree.total
            assert second_tree.green == first_tree.green
        finally:
            type(path_input).discover = original

    def test_clearing_the_shared_cache_walks_again(self, loader_db):
        """One cache, one clear: the canvas badge's clear also clears this."""
        db, path_input = loader_db
        calls, original = self._count_walks(path_input)
        try:
            location_states(LocLoaded, db=db)
            walked = calls["n"]
            state_mod.clear_discovery_cache()
            location_states(LocLoaded, db=db)
            assert calls["n"] > walked
        finally:
            type(path_input).discover = original

    def test_ttl_expiry_walks_again(self, loader_db, monkeypatch):
        """The cache is a TTL, not an event: after it lapses, the walk runs."""
        import time as _time

        db, path_input = loader_db
        calls, original = self._count_walks(path_input)
        try:
            location_states(LocLoaded, db=db)
            walked = calls["n"]
            # Jump the clock past the TTL rather than sleeping through it.
            real = _time.monotonic
            monkeypatch.setattr(
                _time, "monotonic", lambda: real() + state_mod.DISCOVERY_CACHE_SECONDS + 1
            )
            location_states(LocLoaded, db=db)
            assert calls["n"] > walked
        finally:
            type(path_input).discover = original


# ---------------------------------------------------------------------------
# Several variables at once: the inner join a function node needs
# ---------------------------------------------------------------------------


class TestIntersectedLocations:
    """``intersect_location_states`` — Stage 2 of the schema key picker plan.

    A function node has no single variable, it has INPUTS, and the locations it
    will actually run are the ones every input has. A location one input is
    missing is a location the function cannot be called at.
    """

    def test_a_location_one_input_should_have_but_lacks_is_red(self, states_db):
        """The function cannot run where an input is missing, and the pane says
        so. "Should have" is status.location_status's: every combination of the
        crossed keys' values in the dataset."""
        # LocLoaded exists at S01/t1 alone; LocRaw exists at five locations.
        LocLoaded.save(np.array([1.0]), subject="S01", trial="t1")

        tree = intersect_location_states([LocRaw, LocLoaded], db=states_db)

        assert _state_of(tree, subject="S01", trial="t1") == "green"
        assert _state_of(tree, subject="S01", trial="t2") == "red"
        assert _state_of(tree, subject="S01", trial="t3") == "red"
        assert _state_of(tree, subject="S02", trial="t2") == "red"
        assert _state_of(tree, subject="S02", trial="t1") == "grey"  # excluded
        assert _state_of(tree, subject="S02", trial="t3") == "red"
        assert tree.total == 5

    def test_the_worst_state_across_variables_wins(self, states_db):
        """Green in one input and red in another reads red: the node cannot
        run there, and the pane exists to say which location and why."""
        tree = intersect_location_states([LocRaw, LocFilt], db=states_db)

        # LocRaw is present (green) at all of these; LocFilt supplies the rest.
        assert _state_of(tree, subject="S01", trial="t1") == "green"
        assert _state_of(tree, subject="S01", trial="t2") == "amber"
        assert _state_of(tree, subject="S01", trial="t3") == "red"
        assert _state_of(tree, subject="S02", trial="t2") == "green"

    def test_an_excluded_location_stays_grey(self, states_db):
        """Grey is a decision the user already made and justified. It must not
        be recoloured by a variable that has no record there."""
        tree = intersect_location_states([LocRaw, LocFilt], db=states_db)
        assert _state_of(tree, subject="S02", trial="t1") == "grey"

    def test_one_variable_delegates_rather_than_wrapping(self, states_db):
        one = intersect_location_states([LocFilt], db=states_db)
        direct = location_states(LocFilt, db=states_db)
        assert one.variable == direct.variable == "LocFilt"
        assert one.counts == direct.counts

    def test_no_variables_returns_an_empty_tree_that_says_so(self, states_db):
        tree = intersect_location_states([], db=states_db)
        assert tree.roots == []
        assert tree.total == 0
        assert any("no locations" in note.lower() for note in tree.notes)

    def test_names_are_accepted_as_strings(self, states_db):
        by_class = intersect_location_states([LocRaw, LocFilt], db=states_db)
        by_name = intersect_location_states(["LocRaw", "LocFilt"], db=states_db)
        assert by_name.counts == by_class.counts

    def test_an_intersected_node_names_no_single_record(self, states_db):
        """Several records sit at an intersected location, so naming one would
        be a lie the renderer cannot qualify."""
        tree = intersect_location_states([LocRaw, LocFilt], db=states_db)
        node = _node_at(tree, subject="S01", trial="t1")
        assert node.record_id is None
        assert node.code_version is None

    def test_the_notes_say_which_variables_and_stay_attributable(self, states_db):
        tree = intersect_location_states([LocRaw, LocFilt], db=states_db)
        assert tree.variable == "LocRaw ∩ LocFilt"
        assert any("LocRaw" in note and "LocFilt" in note for note in tree.notes)
        # Per-variable caveats survive, prefixed, rather than being pooled into
        # an unattributable list.
        for note in tree.notes[1:]:
            assert note.startswith("LocRaw:") or note.startswith("LocFilt:")

    def test_it_logs_a_timing_per_variable(self, states_db, caplog):
        """Cost is linear in the inputs, and location_states measured 9.5s on
        a 419-location variable. Which input was slow has to be visible."""
        import logging

        with caplog.at_level(logging.INFO, logger="scidb"):
            intersect_location_states([LocRaw, LocFilt], db=states_db)
        text = "\n".join(r.getMessage() for r in caplog.records)
        assert "intersect_location_states(LocRaw ∩ LocFilt)" in text
        assert "LocRaw=" in text and "LocFilt=" in text


class LocDemo(BaseVariable):
    """One record per session: no task, no minute."""


class LocMinutes(BaseVariable):
    """One record per minute of a task."""


class LocNorms(BaseVariable):
    """One record for the whole dataset: no schema key at all."""


class LocNoData(BaseVariable):
    """Never saved, and made by nothing."""


class LocPicked(BaseVariable):
    pass


@pytest.fixture
def mixed_levels_db(tmp_path):
    db = configure_database(tmp_path / "mixed.duckdb", ["subject", "session", "task", "minute"])
    for subject in ("S01", "S02"):
        LocDemo.save(70.0, subject=subject, session="BL")
        for minute in ("5", "6"):
            LocMinutes.save(float(minute), subject=subject, session="BL", task="6MWT", minute=minute)
    # An input the other has no location for.
    LocDemo.save(71.0, subject="S03", session="BL")
    yield db
    db.close()


class TestInputsAtDifferentLevels:
    """Inputs are joined on the keys they share, so a key only one input has
    (``minute``) stays selectable. Matching whole locations listed none."""

    @pytest.mark.parametrize("order", [[LocDemo, LocMinutes], [LocMinutes, LocDemo]])
    def test_the_finer_inputs_keys_are_kept(self, mixed_levels_db, order, caplog):
        with caplog.at_level("INFO", logger="scidb"):
            tree = intersect_location_states(order, db=mixed_levels_db)
        for subject in ("S01", "S02"):
            for minute in ("5", "6"):
                node = _node_at(tree, subject=subject, session="BL", task="6MWT", minute=minute)
                assert node is not None and node.state == "green"
                assert [k for k, _ in node.path] == ["subject", "session", "task", "minute"]
        assert tree.green == 4
        text = "\n".join(caplog.messages)
        assert "LocMinutes at [['subject', 'session', 'task', 'minute']" in text

    def test_an_exclusion_of_the_coarse_input_covers_the_finer_locations(self, mixed_levels_db):
        from scidb.store.exclusions import exclude_schema

        exclude_schema("withdrew", subject="S02")
        tree = intersect_location_states([LocDemo, LocMinutes], db=mixed_levels_db)
        assert _state_of(tree, subject="S02", session="BL", task="6MWT", minute="6") == "grey"
        assert _state_of(tree, subject="S01", session="BL", task="6MWT", minute="6") == "green"

    @pytest.mark.parametrize("by_rule", [False, True])
    def test_what_the_pane_picks_is_what_a_run_above_minute_reads(self, mixed_levels_db, by_rule):
        """The whole point: run per [subject, session, task] on minute 6 only,
        with the input that has no minute still served."""
        tree = intersect_location_states([LocDemo, LocMinutes], db=mixed_levels_db)
        picked = [
            [list(p) for p in _node_at(tree, subject=s, session="BL", task="6MWT", minute="6").path]
            for s in ("S01", "S02")
        ]
        locations = {"exclude_levels": {"minute": ["5"]}} if by_rule else {"include": picked}
        seen = []

        def loc_pick(age, distance):
            seen.append((age, distance))
            return 1.0

        for_each(
            loc_pick, {"age": LocDemo, "distance": LocMinutes}, [LocPicked],
            subject=["S01", "S02"], session=["BL"], task=["6MWT"], locations=locations,
        )
        assert [(float(a), float(np.squeeze(d))) for a, d in seen] == [(70.0, 6.0), (70.0, 6.0)]

    @pytest.mark.parametrize("position", [0, 1, 2])
    def test_a_whole_dataset_input_serves_every_location(self, mixed_levels_db, position, caplog):
        """The real shape (2026-12-23): a table of norms has no schema keys, so
        it has no node in the tree, and joining on it emptied the pane."""
        LocNorms.save(500.0)
        inputs = [LocDemo, LocMinutes]
        without = intersect_location_states(inputs, db=mixed_levels_db)
        inputs.insert(position, LocNorms)
        with caplog.at_level("INFO", logger="scidb"):
            tree = intersect_location_states(inputs, db=mixed_levels_db)
        assert tree.green == 4
        assert [r.to_dict() for r in tree.roots] == [r.to_dict() for r in without.roots]
        assert "LocNorms at ['whole dataset'], 1 of 1 matched" in "\n".join(caplog.messages)

    def test_a_run_on_the_picked_minute_reads_the_whole_dataset_input(self, mixed_levels_db):
        norms_table = {"M": {"mean": 500.0}, "F": {"mean": 450.0}}
        LocNorms.save(norms_table)
        tree = intersect_location_states([LocDemo, LocMinutes, LocNorms], db=mixed_levels_db)
        picked = [
            [list(p) for p in _node_at(tree, subject=s, session="BL", task="6MWT", minute="6").path]
            for s in ("S01", "S02")
        ]
        seen = []

        def loc_pick_norms(age, distance, norms):
            seen.append((float(age), float(np.squeeze(distance)), norms))
            return 1.0

        for_each(
            loc_pick_norms, {"age": LocDemo, "distance": LocMinutes, "norms": LocNorms}, [LocPicked],
            subject=["S01", "S02"], session=["BL"], task=["6MWT"], locations={"include": picked},
        )
        assert seen == [(70.0, 6.0, norms_table), (70.0, 6.0, norms_table)]

    def test_an_input_with_no_data_empties_the_pane_and_is_named(self, mixed_levels_db):
        LocNorms.save(500.0)
        tree = intersect_location_states(
            [LocDemo, LocMinutes, LocNorms, LocNoData], db=mixed_levels_db
        )
        assert tree.total == 0
        (note,) = [n for n in tree.notes if n.startswith("No locations are listed")]
        assert "LocNoData" in note and "LocNorms" not in note


# ---------------------------------------------------------------------------
# A PathInput with no placeholders
# ---------------------------------------------------------------------------


class LocFixed(BaseVariable):
    """What a single-spreadsheet loader writes."""


def loc_import_fixed(filepath):
    with open(filepath) as fh:
        return float(fh.read().strip())


class TestKeylessPathInput:
    """A template with no ``{placeholders}`` names exactly ONE location.

    The real shape (2026-09-22): ``loadDemographics`` and
    ``loadFunctionalOutcomes`` point at a single fixed spreadsheet and
    distribute it across subjects afterwards. ``discover()`` matched the file
    and returned one combo carrying no schema keys — which
    ``check_pathinput_node_state`` then dropped as falsy, leaving the
    should-run set empty. ``_discovery_gate`` read that as a walk that found
    nothing and disabled itself, so both nodes reported

        PathInput discovery found no files at all, but the function has 16
        realized location(s) — treating discovery as unavailable …

    44 times in one session, advising the user to check a data root that had
    resolved perfectly. Their state was permanently "cannot tell".
    """

    @pytest.fixture
    def fixed_file(self, tmp_path):
        from scifor import PathInput

        root = tmp_path / "data"
        root.mkdir(parents=True, exist_ok=True)
        (root / "demographics.txt").write_text("42.0")
        return PathInput("demographics.txt", root_folder=str(root), name="demographics.txt")

    @pytest.fixture
    def fixed_db(self, tmp_path, fixed_file):
        db = configure_database(tmp_path / "loc_fixed.duckdb", SCHEMA_KEYS)
        yield db, fixed_file
        db.close()

    def test_the_single_match_counts(self, fixed_db):
        """One keyless combo is a should-run set of one, not of zero."""
        db, path_input = fixed_db
        res = check_pathinput_node_state(
            loc_import_fixed, [LocFixed], {"filepath": path_input}, db=db
        )
        assert res["discovered"] == 1
        assert len(res["combos"]) == 1, (
            "the keyless combo was dropped — should-run is empty and the node "
            "can never be evaluated"
        )

    def test_never_run_is_red(self, fixed_db):
        db, path_input = fixed_db
        res = check_pathinput_node_state(
            loc_import_fixed, [LocFixed], {"filepath": path_input}, db=db
        )
        assert res["state"] == "red"
        assert res["counts"]["missing"] == 1

    def test_after_the_run_it_is_green(self, fixed_db):
        db, path_input = fixed_db
        for_each(loc_import_fixed, {"filepath": path_input}, [LocFixed])
        res = check_pathinput_node_state(
            loc_import_fixed, [LocFixed], {"filepath": path_input}, db=db
        )
        assert res["state"] == "green", res
        assert res["counts"]["missing"] == 0

    def test_the_credibility_guard_does_not_fire(self, fixed_db, caplog):
        """The guard exists for an unreachable root, not for a template that
        happens to name one file."""
        import logging

        db, path_input = fixed_db
        for_each(loc_import_fixed, {"filepath": path_input}, [LocFixed])
        with caplog.at_level(logging.WARNING):
            check_node_state(loc_import_fixed, [LocFixed], db=db)
        assert "matched nothing on disk" not in caplog.text
        assert "found no files at all" not in caplog.text

    def test_an_unreachable_root_still_trips_the_guard(self, fixed_db, tmp_path, caplog):
        """The case the guard is for must keep working: the loader has run,
        and then the data root goes away."""
        import logging

        from scifor import PathInput

        db, path_input = fixed_db
        for_each(loc_import_fixed, {"filepath": path_input}, [LocFixed])

        gone = PathInput("demographics.txt", root_folder=str(tmp_path / "nowhere"), name="demographics.txt")
        with caplog.at_level(logging.WARNING):
            res = check_pathinput_node_state(
                loc_import_fixed, [LocFixed], {"filepath": gone}, db=db
            )
        assert res["discovered"] == 0
        assert res["combos"] == []
