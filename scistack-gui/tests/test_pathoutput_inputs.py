"""
Output paths on a function node (GitHub issue #19).

A parameter can receive ``PathOutput(template)`` — stated on the node's Inputs
section, or written there by "Save … Add to pipeline". The statement is the
``pathoutput`` intent aspect (blob key ``pathOutputs``, ``{param: template}``);
it reaches a run as a ``pathoutput`` BINDING, which every consumer only
renders. Before this, a ``plot_`` node on the canvas had no way to be given
its output path at all (custom_plot_service: "never an edge in the GUI").
"""

from __future__ import annotations

import inspect
import logging

import numpy as np
from scidb import BaseVariable
from scifor import PathOutput
from scifor.signature import Argument

from scistack_gui.domain import pathoutput_inputs as po
from scistack_gui.domain.edge_resolver import (
    BINDING_PATHOUTPUT,
    colname_binding,
    parameter_binding,
    pathoutput_binding,
    variable_binding,
)
from scistack_gui.services.execution_service import (
    build_run_inputs,
    derive_target_for_node,
    variable_inputs_view,
)
from scistack_gui.stores import pipeline_store


def _target(**extra) -> dict:
    return {"constants": {}, "bindings": {"df": variable_binding(["RawSignal"]), **extra}}


# ---------------------------------------------------------------------------
# domain/pathoutput_inputs.apply_to_target (pure)
# ---------------------------------------------------------------------------


class TestApplyToTarget:
    def test_an_unwired_param_is_bound_to_its_template(self):
        out = po.apply_to_target(_target(), {"filename": "plots/{subject}.png"})
        assert out["bindings"]["filename"] == {
            "kind": BINDING_PATHOUTPUT, "ref": "plots/{subject}.png", "name": None
        }
        named = po.apply_to_target(_target(), {"filename": "x.png"}, names={"filename": "fig_2"})
        assert named["bindings"]["filename"]["name"] == "fig_2"

    def test_no_iterate_input_is_needed(self):
        """Unlike ColName, an output path resolves from the combo alone."""
        out = po.apply_to_target(_target(), {"filename": "x.png"})
        assert "filename" in out["bindings"]

    def test_the_input_target_is_not_mutated(self):
        target = _target()
        po.apply_to_target(target, {"filename": "x.png"})
        assert "filename" not in target["bindings"]

    def test_other_bindings_and_constants_are_replaced_and_warned(self, caplog):
        target = _target(a=parameter_binding("SCALE"), b=colname_binding())
        target["constants"] = {"c": "old.png"}
        with caplog.at_level(logging.WARNING):
            out = po.apply_to_target(target, {"a": "a.png", "b": "b.png", "c": "c.png"})
        assert {out["bindings"][p]["kind"] for p in "abc"} == {BINDING_PATHOUTPUT}
        assert "c" not in out["constants"]
        assert "replaces its parameter binding" in caplog.text
        assert "replaces its recorded constant" in caplog.text

    def test_a_variable_bound_param_keeps_its_variable(self, caplog):
        with caplog.at_level(logging.WARNING):
            out = po.apply_to_target(_target(), {"df": "x.png"})
        assert out["bindings"]["df"]["kind"] == "variable"
        assert "the variable wins" in caplog.text

    def test_nothing_stated_is_a_plain_copy(self):
        target = _target()
        assert po.apply_to_target(target, {}) == target


# ---------------------------------------------------------------------------
# Storage: put_node_config -> intent store -> get_node_config
# ---------------------------------------------------------------------------


class TestStorage:
    def test_round_trip_is_normalized(self, populated_db, bp_node_id):
        pipeline_store.update_node_config(
            populated_db, bp_node_id, {"pathOutputs": {"z": " b.png ", "a": "a.png", "blank": ""}}
        )
        cfg = pipeline_store.get_node_config(populated_db, bp_node_id)
        assert cfg["pathOutputs"] == {"a": "a.png", "z": "b.png"}

    def test_an_empty_map_clears_it(self, populated_db, bp_node_id):
        pipeline_store.update_node_config(populated_db, bp_node_id, {"pathOutputs": {"a": "a.png"}})
        pipeline_store.update_node_config(populated_db, bp_node_id, {"pathOutputs": {}})
        assert "pathOutputs" not in pipeline_store.get_node_config(populated_db, bp_node_id)

    def test_other_settings_saves_leave_it_alone(self, populated_db, bp_node_id):
        """The panel sends only the keys it changed; an unrelated save must
        not erase the output path."""
        pipeline_store.update_node_config(populated_db, bp_node_id, {"pathOutputs": {"a": "a.png"}})
        pipeline_store.update_node_config(populated_db, bp_node_id, {"runOptions": {"distribute": False}})
        assert pipeline_store.get_node_config(populated_db, bp_node_id)["pathOutputs"] == {"a": "a.png"}

    def test_it_is_rehydrated_onto_the_canvas_node(self):
        from scistack_gui.domain.graph_builder import _SAVED_CONFIG_KEYS

        assert "pathOutputs" in _SAVED_CONFIG_KEYS


# ---------------------------------------------------------------------------
# Derivation and rendering
# ---------------------------------------------------------------------------


class TestDerivation:
    def test_a_stated_output_path_is_bound_on_every_target(self, populated_db, bp_node_id, caplog):
        pipeline_store.update_node_config(
            populated_db, bp_node_id, {"pathOutputs": {"report": "reports/{subject}.txt"}}
        )
        with caplog.at_level(logging.INFO):
            targets = derive_target_for_node(populated_db, bp_node_id)
        assert targets
        for t in targets:
            assert t["bindings"]["report"] == pathoutput_binding("reports/{subject}.txt")
        assert "output path(s) stated" in caplog.text

    def test_build_run_inputs_renders_a_pathoutput(self, populated_db):
        inputs = build_run_inputs(
            _target(filename=pathoutput_binding("plots/{subject}.png")), "f", populated_db
        )
        assert isinstance(inputs["filename"], PathOutput)
        assert str(inputs["filename"].template) == "plots/{subject}.png"

    def test_the_template_is_not_identity_but_the_name_is(self):
        """scidb keys a PathOutput by its NAME (figure_identity), never its
        template; the GUI's prediction must agree with ForEachConfig."""
        from scidb import PathOutput
        from scidb.run.foreach_config import ForEachConfig

        from scistack_gui.domain.variant_resolver import compute_call_id

        base = _target()
        a = po.apply_to_target(base, {"filename": "x.png"})
        moved = po.apply_to_target(base, {"filename": "elsewhere/x.png"})
        renamed = po.apply_to_target(base, {"filename": "x.png"}, names={"filename": "x_2"})
        assert compute_call_id("plot_x", a) == compute_call_id("plot_x", moved)
        assert compute_call_id("plot_x", a) != compute_call_id("plot_x", renamed)
        # An unnamed statement is named by the function, exactly as the run names it.
        fwd = ForEachConfig(
            lambda: None, {"filename": PathOutput("x.png", name="x")}
        ).call_site().path_outputs
        assert fwd == {"filename": "x"}

    def test_a_matlab_run_is_given_the_path(self):
        view = variable_inputs_view([_target(filename=pathoutput_binding("x.png"))], "plot_x")
        assert view["filename"] == {"path_output": {"template": "x.png", "name": "x"}}

    def test_the_matlab_command_leaves_out_only_scidbs_own_default(self):
        from scidb import DEFAULT_FIGURE_TEMPLATE, FIGURE_PATH_PARAM

        default = pathoutput_binding(DEFAULT_FIGURE_TEMPLATE, "x")
        view = variable_inputs_view([_target(**{FIGURE_PATH_PARAM: default})], "plot_x")
        assert FIGURE_PATH_PARAM not in view
        # An argument the function has must be filled, whatever the template.
        assert "filename" in variable_inputs_view([_target(filename=default)], "plot_x")

    def test_the_matlab_command_text(self):
        from scistack_gui.services.matlab_command_format import _variable_input_items

        items = dict(_variable_input_items({"filename": {"path_output": {"template": "a/{subject}.png", "name": "x"}}}))
        assert items == {"filename": 'scifor.PathOutput("a/{subject}.png", name="x")'}


class TestFileTypes:
    """``pathOutputFormats``: the file types one run saves a figure as."""

    def _save(self, db, node_id, **config):
        pipeline_store.update_node_config(db, node_id, config)
        return pipeline_store.get_node_config(db, node_id)

    def test_stored_beside_the_path_and_kept_by_other_edits(self, populated_db, bp_node_id):
        cfg = self._save(populated_db, bp_node_id, pathOutputs={"a": "a.png"},
                         pathOutputNames={"a": "n"}, pathOutputFormats={"a": ["svg", "png"]})
        assert cfg["pathOutputFormats"] == {"a": ["png", "svg"]}
        cfg = self._save(populated_db, bp_node_id, pathOutputNames={"a": "renamed"})
        assert cfg["pathOutputFormats"] == {"a": ["png", "svg"]}
        cfg = self._save(populated_db, bp_node_id, pathOutputs={"a": "b.png"}, pathOutputFormats={})
        assert "pathOutputFormats" not in cfg
        assert cfg["pathOutputNames"] == {"a": "renamed"}

    def test_a_run_gets_them(self, populated_db, bp_node_id):
        self._save(populated_db, bp_node_id, pathOutputs={"report": "r.png"},
                   pathOutputFormats={"report": ["png", "eps"]})
        targets = derive_target_for_node(populated_db, bp_node_id)
        assert targets
        binding = targets[0]["bindings"]["report"]
        assert binding == pathoutput_binding("r.png", None, ["png", "eps"])
        inputs = build_run_inputs(_target(report=binding), "f", populated_db)
        assert inputs["report"].formats == ("png", "eps")

    def test_the_default_path_with_types_is_in_the_matlab_command(self):
        from scidb import DEFAULT_FIGURE_TEMPLATE, FIGURE_PATH_PARAM
        from scistack_gui.services.matlab_command_format import _variable_input_items

        stated = pathoutput_binding(DEFAULT_FIGURE_TEMPLATE, "x", ["png", "svg"])
        view = variable_inputs_view([_target(**{FIGURE_PATH_PARAM: stated})], "plot_x")
        items = dict(_variable_input_items({FIGURE_PATH_PARAM: view[FIGURE_PATH_PARAM]}))
        assert items[FIGURE_PATH_PARAM].endswith('name="x", formats=["png" "svg"])')

    def test_they_are_rehydrated_onto_the_canvas_node(self):
        from scistack_gui.domain.graph_builder import _SAVED_CONFIG_KEYS

        assert "pathOutputFormats" in _SAVED_CONFIG_KEYS


class TestFigureOutput:
    """``figure_output``: where a ``plot_`` node saves, for its run, its panel
    and its MATLAB command."""

    @staticmethod
    def plain(df, color="red"): ...

    @staticmethod
    def takes_path(df, filename): ...

    @staticmethod
    def two_open(df, filename, scale): ...

    def output(self, fn, filled=("df",), templates=None, names=None):
        return po.figure_output(
            "plot_x", fn, list(inspect.signature(fn).parameters), set(filled), templates, names
        )

    def test_nothing_stated_is_scidbs_default(self):
        assert self.output(self.plain) == {
            "param": "figure_path", "template": "{name}/{auto}.png", "name": "x", "formats": [], "stated": False
        }

    def test_an_unfilled_argument_is_not_given_a_path_by_itself(self):
        """Nothing stated: it may be data the user forgot to connect."""
        assert self.output(self.takes_path) is None
        assert self.output(self.plain, filled=()) is None

    def test_a_stated_path_goes_to_the_one_unfilled_argument(self):
        out = self.output(self.takes_path, templates={"figure_path": "a.png"}, names={"figure_path": "fig"})
        assert out == {"param": "filename", "template": "a.png", "name": "fig", "formats": [], "stated": True}

    def test_a_stated_path_never_guesses_between_two(self):
        assert self.output(self.two_open, templates={"figure_path": "a.png"})["param"] == "figure_path"

    def test_a_path_stated_for_its_argument_stays_there(self):
        assert self.output(self.takes_path, templates={"filename": "a.png"})["param"] == "filename"

    def test_a_matlab_function_is_known_by_its_argument_names(self):
        stated = po.figure_output("plot_x", None, ["df", "filename"], {"df"}, {"figure_path": "a.png"})
        assert stated["param"] == "filename"
        assert po.figure_output("plot_x", None, ["df"], {"df"})["param"] == "figure_path"


def test_an_optional_argument_with_an_output_path_stays_drawn():
    from scistack_gui.domain.graph_builder import assign_input_ports

    args = [
        Argument("df", inspect.Parameter.POSITIONAL_OR_KEYWORD),
        Argument("filename", inspect.Parameter.POSITIONAL_OR_KEYWORD, default=None),
    ]

    def node(paths):
        return {
            "id": "fn__plot_x__abc",
            "type": "functionNode",
            "data": {
                "label": "plot_x",
                "input_params": {"df": "RawSignal"},
                "constant_params": [],
                "pathOutputs": paths,
            },
        }

    hidden, shown = node({}), node({"filename": "x.png"})
    assign_input_ports([hidden, shown], {"plot_x": args})
    assert "filename" not in hidden["data"]["input_ports"]
    assert "filename" in shown["data"]["input_ports"]


# ---------------------------------------------------------------------------
# End to end: a GUI-built target writes its file under [outputs] folder
# ---------------------------------------------------------------------------


class SignalReport(BaseVariable):
    pass


def write_report(signal, report):
    from pathlib import Path

    Path(report).parent.mkdir(parents=True, exist_ok=True)
    Path(report).write_text(f"{float(np.mean(signal)):.3f}", encoding="utf-8")
    return str(report)


def test_a_gui_target_writes_under_the_output_folder(populated_db, tmp_path):
    from scidb import for_each
    from scifor.project import outputs, schema_order
    from scifor.project.root import get_project_root, set_project_root

    previous = get_project_root()
    (tmp_path / "scistack.toml").write_text('modules = []\n[outputs]\nfolder = "out"\n', encoding="utf-8")
    set_project_root(tmp_path)
    outputs.clear_cache()
    schema_order.clear_cache()
    try:
        target = {
            "constants": {},
            "bindings": {
                "signal": variable_binding(["RawSignal"]),
                "report": pathoutput_binding("reports/{subject}_{session}.txt"),
            },
        }
        inputs = build_run_inputs(target, "write_report", populated_db)
        for_each(write_report, inputs=inputs, outputs=[SignalReport], subject=[1], session=["pre"])
    finally:
        set_project_root(previous)
        outputs.clear_cache()
        schema_order.clear_cache()

    written = tmp_path / "out" / "reports" / "1_pre.txt"
    assert written.exists()
    assert SignalReport.load(subject=1, session="pre").data == str(written)
