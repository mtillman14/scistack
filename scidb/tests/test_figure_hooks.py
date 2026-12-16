"""Figure hooks: the project's ``[[figure_hooks]]`` finish every figure.

``.claude/plan-plot-types-first-class.md`` (stage 6). A hook is a function
whose first parameter is ``fig``. These tests run real ``for_each`` plot
endpoints against a project config and check: hooks run in order on the
saved figure, a function can opt out, a raising hook fails the figure with
its name, a hook change changes the plot function's code hash (so figures go
stale) and only then, the stamp names the hooks, and a script can apply them.
"""

from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pytest  # noqa: E402

from scidb import (  # noqa: E402
    BaseVariable,
    FigureHookError,
    PathOutput,
    apply_figure_hooks,
    configure_database,
    for_each,
    is_figure_hook,
)
from scidb import figure_hooks  # noqa: E402
from scidb.store.database import _local  # noqa: E402

SCHEMA = ["subject"]
SEEN: list[dict] = []


def brand_for_test(fig, context=None, footer: str = "LAB", size: float = 6.0):
    """A hook: a footer, and a record of what it was given."""
    SEEN.append({"hook": "brand", "fig": fig, "context": context, "footer": footer,
                 "current": plt.gcf() is fig})
    fig.text(0.99, 0.01, footer, ha="right", fontsize=size)


def second_for_test(fig):
    SEEN.append({"hook": "second", "fig": fig})


def broken_for_test(fig):
    raise ValueError("no logo file")


class HookSignal(BaseVariable):
    schema_version = 1


class HookFigure(BaseVariable):
    schema_version = 1


def plot_hooked(signal, filename):
    fig, ax = plt.subplots()
    ax.plot(np.asarray(signal).ravel())
    return fig


def plot_unbranded(signal, filename):
    fig, ax = plt.subplots()
    ax.plot(np.asarray(signal).ravel())
    return fig


plot_unbranded.figure_hooks = False


def _write_config(root, hooks: str) -> None:
    from scifor.project import config_file, schema_order
    from scifor.project import figure_hooks as config_hooks

    (root / "scistack.toml").write_text(f"modules = []\n\n{hooks}\n", encoding="utf-8")
    schema_order.clear_cache()
    config_hooks.clear_cache()
    config_file._forget_cached_reads()


@pytest.fixture
def project(tmp_path):
    from scifor.project.root import set_project_root

    set_project_root(tmp_path)
    SEEN.clear()
    db = configure_database(tmp_path / "hooks.duckdb", SCHEMA)
    HookSignal.save(np.array([0.0, 1.0, 2.0]), subject="1")
    HookSignal.save(np.array([2.0, 1.0, 0.0]), subject="2")
    yield tmp_path, db
    db.close()
    if hasattr(_local, "database"):
        delattr(_local, "database")
    set_project_root(None)
    _write_config(tmp_path, "")


BRAND = '[[figure_hooks]]\nfunction = "brand_for_test"\nfooter = "ACME"\n\n[[figure_hooks]]\nfunction = "second_for_test"'


def _run(fn, root, db, **kwargs):
    (root / "plots").mkdir(exist_ok=True)
    return for_each(
        fn,
        inputs={"signal": HookSignal, "filename": PathOutput(str(root / "plots" / "{subject}.png"), name="out")},
        subject=["1", "2"],
        db=db,
        **kwargs,
    )


def test_hooks_run_in_order_on_every_pipeline_figure(project):
    root, db = project
    _write_config(root, BRAND)
    _run(plot_hooked, root, db)
    assert [s["hook"] for s in SEEN] == ["brand", "second", "brand", "second"]
    brand = SEEN[0]
    assert brand["footer"] == "ACME"  # the config's option, not the default
    assert brand["current"], "the hook's figure must be pyplot's current figure"
    assert brand["context"].purpose == "pipeline"
    assert brand["context"].drawn_by == "plot_hooked"
    assert brand["context"].path.endswith(".png")
    assert (root / "plots" / "1.png").exists()


def test_a_function_can_opt_out(project):
    root, db = project
    _write_config(root, BRAND)
    _run(plot_unbranded, root, db)
    assert SEEN == []
    assert (root / "plots" / "1.png").exists()


def test_no_hooks_means_nothing_runs(project):
    root, db = project
    _write_config(root, "")
    _run(plot_hooked, root, db)
    assert SEEN == []


def test_a_raising_hook_fails_the_figure_naming_the_hook(project):
    root, db = project
    _write_config(root, '[[figure_hooks]]\nfunction = "broken_for_test"')
    fig, _ax = plt.subplots()
    with pytest.raises(FigureHookError, match="broken_for_test"):
        apply_figure_hooks(fig)


def test_an_unknown_hook_is_named(project):
    root, _db = project
    _write_config(root, '[[figure_hooks]]\nfunction = "no_such_hook"')
    with pytest.raises(FigureHookError, match="no_such_hook"):
        figure_hooks.resolve_hooks()


def test_a_function_that_does_not_take_fig_is_refused(project):
    root, _db = project
    _write_config(root, '[[figure_hooks]]\nfunction = "plot_hooked"')
    with pytest.raises(FigureHookError, match="'fig'"):
        figure_hooks.resolve_hooks()


def test_the_plot_functions_hash_covers_the_hooks(project):
    from scidb.run.foreach_config import _compute_fn_hash, function_hash_for

    root, _db = project
    _write_config(root, "")
    bare = _compute_fn_hash(plot_hooked)
    _write_config(root, BRAND)
    branded = _compute_fn_hash(plot_hooked)
    assert branded != bare
    # the read path agrees with the save path
    assert function_hash_for(plot_hooked) == branded
    _write_config(root, BRAND.replace('"ACME"', '"ACME 2"'))
    assert _compute_fn_hash(plot_hooked) not in (bare, branded)
    # an opted-out function, and a non-plot function, keep their own hash
    _write_config(root, "")
    unbranded = _compute_fn_hash(plot_unbranded)
    _write_config(root, BRAND)
    assert _compute_fn_hash(plot_unbranded) == unbranded
    assert _compute_fn_hash(brand_for_test) == _compute_fn_hash(brand_for_test)


def test_skip_computed_skips_hooked_figures_until_a_hook_changes(project):
    """The skip check must use the same hook-folded hash the save path stores.
    It hashed the bare code, so with any hook configured every figure was
    re-drawn on every skip_computed run (2026-12-03)."""
    root, db = project
    _write_config(root, BRAND)
    _run(plot_hooked, root, db, skip_computed=True)
    SEEN.clear()
    _run(plot_hooked, root, db, skip_computed=True)
    assert SEEN == [], "an unchanged hooked figure is up to date"
    _write_config(root, BRAND.replace('"ACME"', '"ACME 2"'))
    _run(plot_hooked, root, db, skip_computed=True)
    assert [s["footer"] for s in SEEN if s["hook"] == "brand"] == ["ACME 2", "ACME 2"]


def test_the_artifact_stamp_names_the_hooks(project):
    from scidb import read_artifact_stamp

    root, db = project
    _write_config(root, BRAND)
    _run(plot_hooked, root, db)
    stamp = read_artifact_stamp(str(root / "plots" / "1.png"))
    assert [h["function"] for h in stamp["hooks"]] == ["brand_for_test", "second_for_test"]
    assert stamp["hooks"][0]["options"] == {"footer": "ACME"}


def test_a_script_applies_the_projects_hooks(project):
    root, _db = project
    _write_config(root, BRAND)
    fig, _ax = plt.subplots()
    assert apply_figure_hooks(fig, drawn_by="my notebook") is fig
    assert [t.get_text() for t in fig.texts] == ["ACME"]
    assert SEEN[0]["context"].drawn_by == "my notebook"


def test_a_hook_may_return_a_replacement_figure(project):
    replacement = plt.figure()
    hook = figure_hooks.ResolvedHook("swap", lambda fig: replacement, {})
    fig, _ax = plt.subplots()
    assert figure_hooks.finish(fig, hooks=[hook]) is replacement


def test_a_hook_returning_something_else_is_refused(project):
    hook = figure_hooks.ResolvedHook("bad", lambda fig: "done", {})
    fig, _ax = plt.subplots()
    with pytest.raises(FigureHookError, match="bad"):
        figure_hooks.finish(fig, hooks=[hook])


def test_a_figure_that_is_not_matplotlib_is_left_alone(project):
    hook = figure_hooks.ResolvedHook("brand", brand_for_test, {})
    not_mpl = object()
    assert figure_hooks.finish(not_mpl, hooks=[hook]) is not_mpl
    assert SEEN == []


@pytest.mark.parametrize(
    "fn, expected",
    [(brand_for_test, True), (second_for_test, True), (plot_hooked, False), (lambda x: x, False)],
    ids=["hook", "bare-hook", "plot_", "no-fig"],
)
def test_what_can_be_a_hook(fn, expected):
    assert is_figure_hook(fn) is expected


def test_the_config_round_trips_through_the_writer(tmp_path):
    from scifor.project import config_file
    from scifor.project.figure_hooks import hooks_in, with_hooks

    hooks = with_hooks([
        {"function": "lab.brand", "footer": "ACME", "size": 6.5, "dark": True},
        {"function": "lab.second"},
        {"no function": 1},
        {"function": "lab.third", "bad": [1, 2]},
    ])
    path = config_file.write(tmp_path / "scistack.toml", {"modules": [], "figure_hooks": hooks})
    text = path.read_text()
    assert "[[figure_hooks]]" in text
    read = hooks_in(path)
    assert [h.function for h in read] == ["lab.brand", "lab.second", "lab.third"]
    assert read[0].options == {"footer": "ACME", "size": 6.5, "dark": True}
    assert read[2].options == {}


# ---------------------------------------------------------------------------
# Hooks that run BEFORE drawing: they set rcParams (2026-12-15)
# ---------------------------------------------------------------------------

DRAWN: list[dict] = []


def house_fonts(font_dir: Path, size: float = 14.0):
    """As a lab writes it: no fig, a Path, plt.rcParams."""
    SEEN.append({"hook": "house", "font_dir": font_dir})
    plt.rcParams["text.color"] = "#6e6259"
    plt.rcParams["xtick.color"] = "#6e6259"
    plt.rcParams["font.family"] = ["monospace"]
    plt.rcParams["font.size"] = size


def house_default(**_):
    plt.rcParams["lines.linewidth"] = matplotlib.rcParamsDefault["lines.linewidth"]


def house_broken():
    plt.rcParams["text.color"] = "red"
    raise ValueError("no fonts")


def plot_styled(signal, filename):
    fig, ax = plt.subplots()
    ax.plot(np.asarray(signal).ravel())
    title = ax.set_title("t")
    DRAWN.append({"color": title.get_color(), "family": title.get_fontfamily(),
                  "size": plt.rcParams["font.size"]})
    return fig


HOUSE = ('[[figure_hooks]]\nfunction = "house_fonts"\nwhen = "before"\nfont_dir = "/fonts"\n\n'
         '[[figure_hooks]]\nfunction = "second_for_test"')


def test_a_before_hook_styles_what_the_function_draws(project):
    root, db = project
    DRAWN.clear()
    _write_config(root, HOUSE)
    before = dict(matplotlib.rcParams)
    _run(plot_styled, root, db)
    assert [d["color"] for d in DRAWN] == ["#6e6259", "#6e6259"]
    assert DRAWN[0]["family"] == ["monospace"] and DRAWN[0]["size"] == 14.0
    assert dict(matplotlib.rcParams) == before, "nothing leaks into the next figure"
    # Once per process, however many figures; the config's text became a Path.
    assert [s["hook"] for s in SEEN].count("house") == 1
    assert SEEN[0]["font_dir"] == Path("/fonts")
    assert [s["hook"] for s in SEEN].count("second") == 2


def test_a_before_hook_that_picks_the_current_value_still_chose_it():
    hook = figure_hooks.ResolvedHook("house_default", house_default, {}, "before")
    assert set(figure_hooks.before_settings([hook])) == {"lines.linewidth"}


def test_a_raising_before_hook_is_named_and_leaves_rcparams_alone():
    before = dict(matplotlib.rcParams)
    hook = figure_hooks.ResolvedHook("house_broken", house_broken, {}, "before")
    with pytest.raises(FigureHookError, match="house_broken.*no fonts"):
        figure_hooks.before_settings([hook])
    assert dict(matplotlib.rcParams) == before
    assert type(matplotlib.rcParams) is matplotlib.RcParams


def test_an_opted_out_function_gets_neither_phase(project):
    root, db = project
    _write_config(root, HOUSE)
    _run(plot_unbranded, root, db)
    assert SEEN == []


@pytest.mark.parametrize("entry, message", [
    ('function = "house_default"', 'when = "before"'),
    ('function = "second_for_test"\nwhen = "before"', "takes 'fig'"),
    ('function = "second_for_test"\nwhen = "during"', "during"),
], ids=["no-fig", "fig-before", "unknown-when"])
def test_a_hook_in_the_wrong_phase_is_refused_with_the_fix(project, entry, message):
    root, _db = project
    _write_config(root, f"[[figure_hooks]]\n{entry}")
    with pytest.raises(FigureHookError, match=message):
        figure_hooks.resolve_hooks()


def test_before_hooks_join_the_identity_and_after_lists_keep_theirs(project):
    import hashlib
    import json

    from scicanonicalhash import compute_function_hash

    after = figure_hooks.ResolvedHook("second_for_test", second_for_test, {})
    # The formula every database so far was written with: no figure goes stale.
    recorded = hashlib.sha256(json.dumps(
        [{"function": "second_for_test", "hash": compute_function_hash(second_for_test), "options": {}}],
        sort_keys=True, default=str,
    ).encode()).hexdigest()
    assert figure_hooks.hooks_digest([after]) == recorded
    small = figure_hooks.ResolvedHook("house_fonts", house_fonts, {"size": 8.0}, "before")
    large = figure_hooks.ResolvedHook("house_fonts", house_fonts, {"size": 9.0}, "before")
    assert len({figure_hooks.hooks_digest([h]) for h in (after, small, large)}) == 3


def test_when_round_trips_through_the_writer(tmp_path):
    from scifor.project import config_file
    from scifor.project.figure_hooks import hooks_in, with_hooks

    hooks = with_hooks([{"function": "a", "when": "before", "size": 9}, {"function": "b", "when": "after"}])
    assert hooks == [{"function": "a", "when": "before", "size": 9}, {"function": "b"}]
    read = hooks_in(config_file.write(tmp_path / "scistack.toml", {"modules": [], "figure_hooks": hooks}))
    assert [(h.function, h.when, h.options) for h in read] == [("a", "before", {"size": 9}), ("b", "after", {})]


# ---------------------------------------------------------------------------
# A function that takes no path (2026-12-16): scidb names the file
# ---------------------------------------------------------------------------


def plot_no_path(signal):
    fig, ax = plt.subplots()
    ax.plot(np.asarray(signal).ravel())
    ax.set_title("t")
    return fig


def test_both_phases_reach_the_file_and_the_viewer_without_a_path_argument(project, monkeypatch):
    from scidb import preview_figure
    from scidb.run.pipeline import Pipeline

    root, db = project
    monkeypatch.chdir(root)  # the default path is relative, as in a GUI run
    _write_config(root, HOUSE + "\n\n" + BRAND.split("\n\n")[0])
    for_each(plot_no_path, inputs={"signal": HookSignal}, subject=["1", "2"], db=db)
    saved = root / "plots" / "no_path" / "HookSignal_1.png"
    assert saved.exists()
    # The "before" hook runs once per process, maybe in an earlier test: the
    # title's colour below shows it reached this figure.
    after = [s for s in SEEN if s["hook"] != "house"]
    assert [s["hook"] for s in after] == ["second", "brand", "second", "brand"]
    assert Path(after[1]["context"].path) == saved.relative_to(root)

    def show(fig):
        fig.savefig(root / "viewer.png")
        return {"title": fig.axes[0].title.get_color(), "texts": [t.get_text() for t in fig.texts]}

    pipe = Pipeline("viewer", db=db)
    for_each(plot_no_path, inputs={"signal": HookSignal}, subject=["1", "2"], db=db, pipeline=pipe)
    shown = preview_figure(pipe.steps, show=show)
    assert shown.result == {"title": "#6e6259", "texts": ["ACME"]}
    assert SEEN[-1]["context"].purpose == "preview"
    assert np.array_equal(plt.imread(root / "viewer.png"), plt.imread(saved))
