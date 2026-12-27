"""Where a PathInput's files are (``path_input_service.set_data_folder``).

The promises: the project's files hold a root's NAME, the folder is in this
computer's machine.toml only; PathInputs sharing a folder move together; and
data in the project folder needs no named root, notice or question at all.
"""

import pytest
from scifor.project import machine

from scistack_gui.project import registry, startup
from scistack_gui.services.path_input_service import data_folder, set_data_folder

OLD = "Q:\\lab\\old"


@pytest.fixture
def declare(tmp_path, populated_db):
    """``declare(toml rows, code="")`` -> the project's entities file, loaded."""
    from scistack_gui.project import config as config_mod
    from scistack_gui.runtime.db import get_db_path

    def _declare(rows: str, code: str = ""):
        entities = tmp_path / "entities.toml"
        entities.write_text(f"variables = []\n\n[parameters]\n\n[path_inputs]\n{rows}")
        (tmp_path / "mine.py").write_text(f"import scidb\n{code}")
        (tmp_path / "scistack.toml").write_text(
            'modules = ["mine.py"]\nentities_file = "entities.toml"\n'
        )
        registry.load_from_config(config_mod.load_config(None, get_db_path()))
        return entities

    return _declare


def _row(name, template, root=None):
    if root is None:
        return f"{name} = '{template}'\n"
    return f"{name} = {{ template = '{template}', root_folder = '{root}' }}\n"


def _roots():
    return dict(machine.machine_config().roots)


def _declared(name):
    pi = registry.get_path_inputs_registry()[name]
    return pi.path_template, (str(pi.root_folder) if pi.root_folder is not None else None)


def test_a_literal_folder_becomes_a_root_for_every_path_input_sharing_it(declare, tmp_path_factory):
    new = tmp_path_factory.mktemp("mac_copy")
    entities = declare(
        _row("A", "{subject}/a.csv", OLD) + _row("B", "{subject}/b.csv", OLD)
        + _row("OTHER", "{subject}/o.csv", "Q:\\elsewhere") + _row("HERE", "{subject}/h.csv")
    )
    assert data_folder("A")["shared_with"] == ["B"]

    result = set_data_folder("A", str(new))

    assert result == {"ok": True, "moved": ["A", "B"], "locked": []}
    ((name, folder),) = _roots().items()
    assert folder == str(new)
    assert _declared("A") == ("{subject}/a.csv", f"{{{name}}}")
    assert _declared("B") == ("{subject}/b.csv", f"{{{name}}}")
    assert _declared("OTHER")[1] == "Q:\\elsewhere"
    assert _declared("HERE") == ("{subject}/h.csv", None)
    assert str(new) not in entities.read_text()  # never in the project
    shown = data_folder("A")
    assert (shown["root"], shown["folder"], shown["missing"]) == (name, str(new), None)


def test_a_root_already_declared_changes_on_this_computer_only(declare, tmp_path_factory):
    new = tmp_path_factory.mktemp("data")
    entities = declare(_row("A", "a.csv", "{lab}") + _row("B", "b.csv", "{lab}"))
    before = entities.read_text()
    assert data_folder("A")["folder"] is None and data_folder("A")["missing"]

    assert set_data_folder("A", str(new))["moved"] == ["A", "B"]

    assert entities.read_text() == before
    assert _roots() == {"lab": str(new)}


def test_a_root_the_project_settings_use_too_is_not_moved(declare, tmp_path, tmp_path_factory):
    shared, new = tmp_path_factory.mktemp("rto"), tmp_path_factory.mktemp("new")
    declare(_row("A", "a.csv", "{rto}"))
    machine.set_root("rto", str(shared))
    config = tmp_path / "scistack.toml"
    config.write_text(config.read_text() + '# modules = ["{rto}/libraries"]\n')

    assert set_data_folder("A", str(new))["ok"]

    assert _roots()["rto"] == str(shared)
    assert _roots()[_declared("A")[1].strip("{}")] == str(new)


def test_only_this_one_leaves_the_others(declare, tmp_path_factory):
    first, second = tmp_path_factory.mktemp("first"), tmp_path_factory.mktemp("second")
    declare(_row("A", "a.csv", "{lab}") + _row("B", "b.csv", "{lab}"))
    machine.set_root("lab", str(first))

    assert set_data_folder("A", str(second), only_this=True)["moved"] == ["A"]

    assert _declared("B")[1] == "{lab}" and _roots()["lab"] == str(first)
    assert _declared("A")[1] != "{lab}"
    assert _roots()[_declared("A")[1].strip("{}")] == str(second)


def test_a_folder_in_the_project_is_kept_as_the_root_folder(declare, tmp_path):
    """2026-12-26: it went into the template instead, so the box came back
    empty and giving the folder again made ``data/data/{subject}``."""
    (tmp_path / "data" / "raw").mkdir(parents=True)
    declare(_row("A", "{subject}/a.csv", "{lab}"))

    for typed in ("data/raw", str(tmp_path / "data" / "raw"), str(tmp_path / "data" / "raw"), "data\\raw\\"):
        assert set_data_folder("A", typed)["ok"]
        assert _declared("A") == ("{subject}/a.csv", "data/raw")
    assert data_folder("A") == {
        "written": "data/raw", "root": None, "folder": None, "missing": None, "shared_with": [],
        "editable": True,
    }
    assert startup.check_path_input_folders() is None
    assert _roots() == {}


def test_path_inputs_sharing_a_folder_in_the_project_move_together(declare, tmp_path):
    (tmp_path / "data").mkdir()
    (tmp_path / "data2").mkdir()
    declare(_row("A", "{subject}/a.csv", "data") + _row("B", "b.csv", str(tmp_path / "data")) + _row("C", "c.csv"))
    assert data_folder("A")["shared_with"] == ["B"]
    assert set_data_folder("A", "data2")["moved"] == ["A", "B"]
    assert _declared("B") == ("b.csv", "data2") and _declared("C") == ("c.csv", None)


def test_a_relative_folder_outside_the_project_gets_a_root(declare, tmp_path):
    outside = tmp_path.parent / f"{tmp_path.name}_out"
    outside.mkdir()
    declare(_row("A", "a.csv"))
    assert set_data_folder("A", f"../{outside.name}")["ok"]
    assert list(_roots().values()) == [str(outside)]


def test_a_refused_folder_says_why_in_the_log(declare, caplog):
    declare(_row("A", "a.csv"))
    with caplog.at_level("WARNING"):
        assert not set_data_folder("A", "nowhere")["ok"]
    assert "'nowhere' refused" in caplog.text and "no such folder" in caplog.text


def test_the_node_shows_the_real_folder(declare, tmp_path_factory):
    from scistack_gui.domain.graph_builder import build_path_input_nodes

    machine.set_root("lab", str(tmp_path_factory.mktemp("lab")))
    rows = {n: {"template": "a.csv", "root_folder": r} for n, r in (("A", "{lab}"), ("B", "data"), ("C", None))}
    shown = {n["data"]["label"]: n["data"]["root_shown"] for n in build_path_input_nodes(rows)}
    assert shown == {"A": _roots()["lab"], "B": "data", "C": None}


def test_back_to_the_project_folder(declare):
    declare(_row("A", "{subject}/a.csv", OLD))
    assert set_data_folder("A", None)["ok"]
    assert _declared("A") == ("{subject}/a.csv", None)


def test_an_absolute_template_gives_up_its_folder(declare, tmp_path_factory):
    new = tmp_path_factory.mktemp("abs")
    declare(_row("A", "Q:/lab/raw/{subject}/a.csv"))
    assert set_data_folder("A", str(new))["ok"]
    template, root = _declared("A")
    assert template == "{subject}/a.csv" and root.startswith("{")


def test_a_path_input_in_code_can_be_pointed_when_it_names_a_root(declare, tmp_path_factory):
    new = tmp_path_factory.mktemp("code")
    declare("", "C = scidb.PathInput('c.csv', name='C', root_folder='{lab}')\n"
                "D = scidb.PathInput('d.csv', name='D', root_folder='/gone/away')\n")
    assert set_data_folder("C", str(new))["ok"]
    assert _roots() == {"lab": str(new)}
    refused = set_data_folder("D", str(new))
    assert not refused["ok"] and "declared in code" in refused["error"]
    assert _roots() == {"lab": str(new)}  # nothing saved for a refusal


@pytest.mark.parametrize("folder", ["/no/such/folder/here", "relative/folder", "Q:\\lab"])
def test_a_folder_that_is_not_here_is_refused(declare, folder):
    entities = declare(_row("A", "a.csv", "{lab}"))
    before = entities.read_text()
    result = set_data_folder("A", folder)
    assert not result["ok"] and folder in result["error"]
    assert _roots() == {} and entities.read_text() == before


def test_the_notice_lists_each_folder_once_and_never_blocks(declare):
    declare(_row("A", "a.csv", OLD) + _row("B", "b.csv", OLD) + _row("C", "c.csv", "{lab}"))
    err = startup.check_path_input_folders()
    assert err.kind == "path_input_folders" and err.blocking is False
    assert err.details.count(OLD) == 1 and "A, B" in err.details and "{lab}" in err.details


def test_data_in_the_project_folder_needs_nothing(declare, tmp_path):
    (tmp_path / "data").mkdir()
    declare(_row("A", "data/{subject}/a.csv") + _row("B", "b.csv", str(tmp_path / "data")))
    assert startup.check_path_input_folders() is None
    assert data_folder("A") == {
        "written": None, "root": None, "folder": None, "missing": None, "shared_with": [],
        "editable": True,
    }
    assert data_folder("B")["written"] == "data"
    assert _roots() == {}


def test_both_transports_answer_the_same(client, declare, tmp_path_factory):
    from scistack_gui.server import METHODS

    new = tmp_path_factory.mktemp("rest")
    declare(_row("A", "a.csv", "{lab}"))
    assert client.put("/api/path-inputs/A/folder", json={"folder": str(new)}).json()["ok"]
    assert client.get("/api/path-inputs/A/folder").json() == METHODS["get_path_input_folder"]({"name": "A"})
    assert client.get("/api/path-inputs/NOPE/folder").status_code == 404
