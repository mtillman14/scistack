"""
Library pipelines on the canvas: seed, lock, re-sync (portability Stage 10,
D-2026-10-08-10; ``.claude/plan-portability.md``).

A library the project lists (``scifor.project.names.library_packages``) may ship
pipeline documents (``scidb.project.library``: a canvas plus the pipelines it
spans). Each is seeded into the canvas tables as LIBRARY-OWNED pipelines:

* ids are DERIVED (``ids.library_pipeline_id`` / ``library_node_id`` /
  ``library_use_id``), so a re-sync writes the same ids and every placement,
  position and node state stays attached;
* ownership is ``pipeline_store._library_pipelines``; the lock that refuses
  edits is ``library_lock``;
* they are not hypotheses, so never tabs: the Libraries list places them.

**Re-sync.** At every discovery pass the document's ``definition_hash`` is
compared with the recorded one. Unchanged: nothing is written. Changed (the
library was upgraded): each of its pipelines' own canvases is cleared
(``pipeline_store.clear_pipeline_content``) and re-applied. Placements OF
the pipeline on the project's canvases are not touched -- they belong to the
project, bindings included.

A pipeline the library no longer ships, or a library no longer listed, is
REPORTED and left as it is (never deleted; the user can hide it).
"""

from __future__ import annotations

import logging
from pathlib import Path

logger = logging.getLogger(__name__)


def sync_libraries(db) -> dict:
    """Seed or re-sync every listed library's pipelines. Returns
    ``{"seeded": [...], "resynced": [...], "unchanged": [...],
    "orphaned": [...], "errors": [...]}`` (entries ``"lib/pipeline"``)."""
    from scidb.project.library import read_library
    from scifor.project.names import library_packages

    from scistack_gui.stores import pipeline_store as ps

    report: dict[str, list] = {
        "seeded": [], "resynced": [], "unchanged": [], "orphaned": [], "errors": [],
    }
    shipped: set[tuple[str, str]] = set()
    libraries = sorted(library_packages())
    logger.info("[library_service] sync: listed libraries %s", libraries or "none")
    for lib in libraries:
        info = read_library(lib)
        report["errors"] += [f"{lib}: {e}" for e in info.errors]
        for lp in info.pipelines:
            shipped.add((lib, lp.name))
            try:
                outcome = _sync_one(db, lp)
            except Exception as e:  # one broken document never stops the rest
                logger.exception("[library_service] %s/%s: sync failed", lib, lp.name)
                report["errors"].append(f"{lib}/{lp.name}: {e}")
                continue
            report[outcome].append(f"{lib}/{lp.name}")

    recorded = {(r["library"], r["pipeline_name"]) for r in ps.list_library_pipelines(db)}
    report["orphaned"] = [f"{lib}/{name}" for lib, name in sorted(recorded - shipped)]

    logger.info(
        "[library_service] sync: seeded %s, resynced %s, unchanged %d, orphaned %s, "
        "%d error(s)",
        report["seeded"],
        report["resynced"],
        len(report["unchanged"]),
        report["orphaned"],
        len(report["errors"]),
    )
    for e in report["errors"]:
        logger.warning("[library_service] %s", e)
    return report


def local_pipeline_ids(db, library: str, document: dict) -> dict[str, str]:
    """Document pipeline id -> this project's pipeline id: THE answer (O11).

    The project's own ``_library_pipelines`` rows first -- a library this
    project shared or copied owns the pipelines it already had, under their
    own ids (plan-library-fork-chain B1/B2) -- and DERIVED ids
    (``ids.library_pipeline_id``) only for a document pipeline no row
    claims (a library seeded here for the first time)."""
    from scistack_gui import ids
    from scistack_gui.stores import pipeline_store as ps

    recorded = {
        r["doc_pipeline_id"]: r["pipeline_id"]
        for r in ps.list_library_pipelines(db)
        if r["library"] == library and r["pipeline_name"] == document["name"]
    }
    out = {
        p["pipeline_id"]: recorded.get(p["pipeline_id"])
        or ids.library_pipeline_id(library, document["name"], p["pipeline_id"])
        for p in document["pipelines"]
    }
    logger.debug(
        "[library_service] %s/%s ids: %d recorded, %d derived",
        library, document["name"],
        sum(1 for d in out if d in recorded), sum(1 for d in out if d not in recorded),
    )
    return out


def _sync_one(db, lp) -> str:
    """Seed, re-sync or leave one library pipeline; returns which."""
    from scistack_gui import ids
    from scistack_gui.stores import library_lock
    from scistack_gui.stores import pipeline_store as ps
    from scistack_gui.services import canvas_snapshot

    from scifor.project.names import authored_libraries

    doc = lp.document
    local = local_pipeline_ids(db, lp.library, doc)
    names = {p["pipeline_id"]: p["name"] for p in doc["pipelines"]}
    owners = {pid: ps.library_owner(db, pid) for pid in local.values()}
    present = {pid: ps.get_pipeline(db, pid) is not None for pid in local.values()}

    if all(present.values()) and all(
        o is not None and o["definition_hash"] == lp.definition_hash for o in owners.values()
    ):
        logger.debug("[library_service] %s/%s unchanged (%s)", lp.library, lp.name, lp.definition_hash[:12])
        return "unchanged"
    # O12: the canvas is the working copy of an authored library's pipeline;
    # its files are what ⇪ Share wrote. Never re-sync the files over it.
    if lp.library in authored_libraries() and all(present.values()) and all(owners.values()):
        logger.info(
            "[library_service] %s/%s: authored here; the canvas is the working copy, not "
            "re-synced from its files (recorded %s, file %s)",
            lp.library, lp.name,
            sorted({(o["definition_hash"] or "")[:12] for o in owners.values()}),
            lp.definition_hash[:12],
        )
        return "unchanged"

    resync = any(present.values())
    old_hash = next((o["definition_hash"] for o in owners.values() if o), None)
    snap = canvas_snapshot.CanvasSnapshot.from_dict(doc["canvas"])

    with library_lock.library_writes():
        for doc_pid, pid in local.items():
            if present[pid]:
                ps.clear_pipeline_content(db, pid)
                if ps.get_pipeline(db, pid)["name"] != names[doc_pid]:
                    ps.rename_pipeline(db, pid, names[doc_pid])
            else:
                ps.create_pipeline(db, names[doc_pid], pipeline_id=pid)
        canvas_snapshot.apply(
            db,
            snap,
            local,
            include_hides=True,
            node_id_for=lambda n: ids.library_node_id(
                lp.library, lp.name, n.node_id, n.node_type, n.label
            ),
            use_id_for=lambda u: ids.library_use_id(lp.library, lp.name, u.use_id),
        )
        for doc_pid, pid in local.items():
            ps.set_library_owner(db, pid, lp.library, lp.name, doc_pid, lp.definition_hash)

    logger.info(
        "[library_service] %s %s/%s: %d pipeline(s) %s; hash %s -> %s; %s",
        "re-synced" if resync else "seeded",
        lp.library,
        lp.name,
        len(local),
        sorted(local.values()),
        (old_hash or "-")[:12],
        lp.definition_hash[:12],
        snap.describe(),
    )
    return "resynced" if resync else "seeded"


def list_libraries(db) -> list[dict]:
    """The Libraries list: every listed library with its schema keys, the
    pipelines it ships (their ROOT pipeline id here, ready to place),
    whether this project AUTHORS it (B4: editable here, ⇪ Share publishes)
    and anything wrong with it. ``[{"library", "schema_keys", "matlab",
    "authored", "derived_from", "pipelines": [{"name", "pipeline_id",
    "seeded"}], "errors"}]``."""
    from scidb.project.library import changed_since_import, read_library, read_origin
    from scifor.project.discovery import authored_library_dirs, library_dir_conflicts
    from scifor.project.names import authored_libraries, library_packages
    from scifor.project.root import project_root

    from scistack_gui.stores import pipeline_store as ps

    root = project_root()
    authored = authored_libraries()
    folders = dict(authored_library_dirs(root))
    conflicts = library_dir_conflicts(root)
    out = []
    for lib in sorted(set(library_packages()) - set(conflicts)):
        info = read_library(lib)
        pipelines = []
        for lp in info.pipelines:
            root = local_pipeline_ids(db, lib, lp.document)[lp.document["root"]]
            pipelines.append(
                {
                    "name": lp.name,
                    "pipeline_id": root,
                    "seeded": ps.library_owner(db, root) is not None,
                }
            )
        folder = folders.get(lib)
        origin = read_origin(folder) if folder is not None else None
        out.append(
            {
                "library": lib,
                "schema_keys": info.schema_keys,
                "matlab": info.matlab_dir is not None,
                "authored": lib in authored,
                "derived_from": info.derived_from,
                "pipelines": pipelines,
                "errors": info.errors,
                #: Where a library FOLDER of this project is (None: installed).
                "folder": str(folder) if folder is not None else None,
                #: Imported from a .scimodule: its file, version, and the
                #: files changed since (None: not imported).
                "origin": None if origin is None else {
                    "file": origin.get("file"),
                    "version": origin.get("version"),
                    "imported_at": origin.get("imported_at"),
                    "changed": changed_since_import(folder) or [],
                },
            }
        )
    for lib, places in sorted(conflicts.items()):
        out.append({
            "library": lib, "schema_keys": None, "matlab": False, "authored": False,
            "derived_from": [], "pipelines": [], "folder": None, "origin": None,
            "errors": [
                f"{lib} is in {len(places)} folders: " + ", ".join(str(p) for p in places)
                + ". Neither is used until one is moved or deleted."
            ],
        })
    logger.info(
        "[library_service] list_libraries: %d librar(ies), %d pipeline(s)",
        len(out),
        sum(len(x["pipelines"]) for x in out),
    )
    return out


def describe_library_file(path: str, into_dir: str) -> dict:
    """What Import would do with ``.scimodule`` *path* into folder
    *into_dir*, before anything is written (the GUI's confirm step):
    ``scidb.project.library.describe_scimodule`` plus ``in_scope``, whether
    this project would find it there without adding *into_dir* to
    ``modules``."""
    from scidb.project.library import describe_scimodule
    from scifor.project.discovery import library_parent_in_scope
    from scifor.project.root import project_root

    _absolute(path, "library file")
    _absolute(into_dir, "folder")
    info = describe_scimodule(path, into_dir)
    info["in_scope"] = library_parent_in_scope(project_root(), Path(into_dir))
    logger.info("[library-import] describe %s into %s: %s", path, into_dir, info)
    return info


def _absolute(raw: str, what: str) -> Path:
    path = Path(raw)
    if not path.is_absolute():
        raise ValueError(f"the {what} must be an absolute path, not {raw!r}")
    return path


def import_library_file(db, path: str, into_dir: str, add_to_modules: bool = False) -> dict:
    """Import: unzip ``.scimodule`` *path* into ``<into_dir>/<name>/``
    (``scidb.project.library.unpack``; refuses an existing folder), add
    *into_dir* to ``modules`` when asked and needed, then reload, so the
    project finds the library by its folder like any other
    (``scifor.project.discovery.authored_library_dirs``). The unzip runs no
    code; the reload imports the library (the GUI asks for trust first)."""
    import time

    from scidb.project.library import unpack
    from scifor.project import names as project_names
    from scifor.project.discovery import (
        authored_library_dirs,
        ensure_authored_libraries_importable,
        library_dir_conflicts,
        library_parent_in_scope,
    )
    from scifor.project.root import project_root

    from scistack_gui.project.config import add_path
    from scistack_gui.runtime.db import get_db_path
    from scistack_gui.services.registry_reload_service import reload_registries_from_disk

    started = time.monotonic()
    into = _absolute(into_dir, "folder")
    _absolute(path, "library file")
    root = project_root()
    report = unpack(path, into)
    unpacked = time.monotonic()
    warnings: list[str] = []
    added_to_modules = None
    if not library_parent_in_scope(root, into):
        if add_to_modules:
            add_path(get_db_path(), into)
            added_to_modules = str(into)
            logger.info("[library-import] added %s to modules", into)
        else:
            warnings.append(
                f"{into} is not one of this project's code folders, so the project does not "
                f"use {report.library}. Add that folder to the project's code folders to use it."
            )
    project_names.clear_cache()
    ensure_authored_libraries_importable(root)
    reload_registries_from_disk(get_db_path())
    sync = sync_libraries(db)
    # Used = THIS folder is the one the project finds under that name (a
    # same-named library elsewhere would not make the import used).
    used = dict(authored_library_dirs(root)).get(report.library) == report.folder
    conflict = library_dir_conflicts(root).get(report.library)
    if conflict:
        warnings.append(
            f"{report.library} is now in {len(conflict)} folders: "
            + ", ".join(str(p) for p in conflict) + ". Neither is used until one is moved or deleted."
        )
    logger.info(
        "[library-import] %s -> %s: used=%s, added_to_modules=%s, unpack %.2fs, reload+sync "
        "%.2fs, %d warning(s)",
        path, report.folder, used, added_to_modules, unpacked - started,
        time.monotonic() - unpacked, len(warnings),
    )
    for w in warnings:
        logger.warning("[library-import] %s", w)
    return {
        "ok": True,
        "report": report.to_dict(),
        "used": used,
        "added_to_modules": added_to_modules,
        "warnings": warnings,
        "sync": sync,
        "libraries": list_libraries(db),
    }


def suggest_key_map(db, pipeline_id: str) -> dict:
    """For placing library pipeline *pipeline_id*: the library's schema keys,
    the project's, and the suggested binding ``key_map`` (library key ->
    project key) from ``scidb.project.schema_map.KeyMap.auto`` -- the Stage 6 owner
    of matching two schemas. A library that declares no schema keys needs
    no map."""
    from scidb.project.library import read_library
    from scidb.project.schema_map import KeyMap

    from scistack_gui.stores import pipeline_store as ps

    owner = ps.library_owner(db, pipeline_id)
    if owner is None:
        raise ValueError(f"{pipeline_id} is not a library pipeline")
    library_keys = read_library(owner["library"]).schema_keys
    project_keys = list(db.dataset_schema_keys)
    if not library_keys:
        return {"library_keys": None, "project_keys": project_keys, "key_map": {}, "unmapped": []}
    km = KeyMap.auto(library_keys, project_keys)
    mapping = km.as_dict()
    return {
        "library_keys": library_keys,
        "project_keys": project_keys,
        # Only the renames and drops; an identity entry needs no binding.
        "key_map": {k: v for k, v in mapping.items() if v is not None and v != k},
        "unmapped": sorted(k for k, v in mapping.items() if v is None),
    }


def _requirements(db, pipeline_id: str) -> "tuple[dict | None, set[str], set[str]]":
    """``(library owner or None, parameter names, PathInput names)`` the
    pipeline *pipeline_id* (and the pipelines it places) refers to. Read from
    the canvas: the nodes are the requirements.

    Any submodule, library or local (user decision 2026-11-18: feature
    parity; a library is only the shareable kind). Callers that compare
    against a library's own files check the owner themselves."""
    from scistack_gui.stores import pipeline_store as ps

    owner = ps.library_owner(db, pipeline_id)
    todo, seen = [pipeline_id], set()
    params: set[str] = set()
    pis: set[str] = set()
    while todo:
        pid = todo.pop()
        if pid in seen:
            continue
        seen.add(pid)
        for meta in ps.get_manual_nodes(db, pid).values():
            if meta["type"] == "parameterNode":
                params.add(meta["label"])
            elif meta["type"] == "pathInputNode":
                pis.add(meta["label"])
        todo += [u["child_pipeline_id"] for u in ps.get_pipeline_uses(db, pid)]
    return owner, params, pis


def placement_check(db, pipeline_id: str) -> dict:
    """Everything placing library pipeline *pipeline_id* needs to ask: the
    suggested key map (:func:`suggest_key_map`) and the Parameters /
    PathInputs it uses that this project does not declare, with the
    library's DEFAULTS (portability Stage 10b: the project declares its own;
    runs resolve those nodes by name in the project's registry)."""
    from scidb.project.library import read_library

    from scistack_gui.project import registry
    from scistack_gui.domain.graph_builder import path_input_display

    owner, params, pis = _requirements(db, pipeline_id)
    if owner is None:
        raise ValueError(f"{pipeline_id} is not a library pipeline")
    info = read_library(owner["library"])
    have_params = registry.get_parameters_registry()
    have_pis = registry.get_path_inputs_registry()
    missing_params = [
        {"name": n, "default": info.parameter_defaults.get(n, [])}
        for n in sorted(params - set(have_params))
    ]
    missing_pis = [
        {"name": n, "default": info.path_input_defaults.get(n, [""])}
        for n in sorted(pis - set(have_pis))
    ]
    # D1: a name the project already declares is the PROJECT's value; the
    # library's default is shown beside it, never written over it.
    project_values = [
        {"name": n, "project": list(have_params[n].values),
         "library": info.parameter_defaults.get(n, [])}
        for n in sorted(params & set(have_params))
    ]
    for n in sorted(pis & set(have_pis)):
        d = path_input_display(have_pis[n])
        project_values.append({
            "name": n,
            "project": [d["template"], *[a["template"] for a in d["alternate_templates"]]],
            "library": info.path_input_defaults.get(n, [""]),
        })
    out = {
        **suggest_key_map(db, pipeline_id),
        "library": owner["library"],
        "missing_parameters": missing_params,
        "missing_path_inputs": missing_pis,
        "project_values": project_values,
    }
    logger.info(
        "[library_service] placement_check %s (%s): missing parameters %s, path inputs %s; "
        "project's own values kept for %s",
        pipeline_id,
        owner["library"],
        [p["name"] for p in missing_params],
        [p["name"] for p in missing_pis],
        [p["name"] for p in project_values],
    )
    return out


def declare_requirements(db, pipeline_id: str, names: "list[str] | None" = None) -> dict:
    """Write the library's defaults for the Parameters / PathInputs the
    project lacks (all of them, or just *names*) into the PROJECT's own
    entities file, through the same services the sidebar's "+" uses. A
    PathInput gets the library's template(s) and a data folder by NAME only
    (one for all of them, ``{load_alice_data}``): where the raw files are is
    the project's to say, and until it does a run refuses."""
    from scifor.project.machine import machine_config, new_root_name

    from scistack_gui.stores import pipeline_store as ps
    from scistack_gui.services.parameter_service import create_parameter
    from scistack_gui.services.path_input_service import create_path_input

    check = placement_check(db, pipeline_id)
    wanted = None if names is None else set(names)
    declared, failed = [], []
    # A name this computer has not mapped: another project's folder for the
    # same library is not this one's.
    library = (ps.library_owner(db, pipeline_id) or {}).get("library") or "library"
    root = "{%s}" % new_root_name(f"{library}_data", machine_config().roots)
    for p in check["missing_parameters"]:
        if wanted is not None and p["name"] not in wanted:
            continue
        result = create_parameter(p["name"], list(p["default"]))
        (declared if result.get("ok", True) else failed).append(
            p["name"] if result.get("ok", True) else {"name": p["name"], "error": result.get("error")}
        )
    for p in check["missing_path_inputs"]:
        if wanted is not None and p["name"] not in wanted:
            continue
        templates = list(p["default"]) or [""]
        result = create_path_input(
            p["name"], templates[0], root,
            [{"template": t, "root_folder": root} for t in templates[1:]] or None,
        )
        (declared if result.get("ok", True) else failed).append(
            p["name"] if result.get("ok", True) else {"name": p["name"], "error": result.get("error")}
        )
    logger.info(
        "[library_service] declare_requirements %s: declared %s, failed %s",
        pipeline_id, declared, failed,
    )
    return {"ok": not failed, "declared": declared, "failed": failed}


# ---------------------------------------------------------------------------
# Placing, and the tunable values of a placement (plan-library-fork-chain
# Stage 3: D1, D2, E1-E8)
# ---------------------------------------------------------------------------


def on_placed(db, child_pipeline_id: str) -> dict:
    """Placing a library pipeline declares what the project lacks, by itself
    (E7): Parameters with the library's defaults, PathInputs with its
    templates and a data folder that is only a name yet. A name the project has is left as it is (D1).
    ``{}`` for a pipeline no library owns."""
    from scistack_gui.stores import pipeline_store as ps

    if ps.library_owner(db, child_pipeline_id) is None:
        return {}
    result = declare_requirements(db, child_pipeline_id)
    logger.info("[library_service] placed %s: declared %s, failed %s",
                child_pipeline_id, result["declared"], result["failed"])
    return result


def unwired_step_values(db, pipeline_ids) -> list[dict]:
    """The STEP VALUES of the canvases *pipeline_ids*: every argument of a
    Python function node that has a default and that no edge feeds
    (``[{"label", "input", "default", "node_id", "pipeline_id"}]``, in
    canvas order). Read from what each canvas DRAWS (its rows, and its edges
    through ``domain.edge_view.effective_edges``, the one owner): an edge the
    user removed (hidden, kept) does not wire an input. One owner for E1's
    tunables and E8's report."""
    from scistack_gui.project import registry
    from scistack_gui.stores import pipeline_store as ps
    from scistack_gui.domain.edge_view import effective_edges
    from scistack_gui.ids import handle_name, strip_placement

    out = []
    for pid in pipeline_ids:
        wired: dict[str, set[str]] = {}
        for e in effective_edges(db, pid, caller="library_service.unwired_step_values").drawn:
            name = handle_name(e.get("targetHandle"))
            if name:
                wired.setdefault(str(strip_placement(e.get("target") or "")), set()).add(name)
        for nid, meta in sorted(ps.get_manual_nodes(db, pid).items()):
            label = meta.get("label")
            if meta.get("type") != "functionNode":
                continue
            # registry.function_arguments: the reader the canvas's ports use
            # too, so "has a default" means the same in both (MATLAB: none).
            fed = wired.get(str(strip_placement(nid)), set())
            for a in registry.function_arguments(label) or []:
                if not a.named or not a.has_default or a.name in fed:
                    continue
                out.append({"label": label, "input": a.name, "default": a.default,
                            "node_id": nid, "pipeline_id": pid})
    return out


def parameter_users(db) -> dict[str, list[str]]:
    """``{Parameter name: [libraries whose pipelines use it]}`` (E6), from
    the requirements of every library pipeline here (O18)."""
    from scistack_gui.stores import pipeline_store as ps

    users: dict[str, set[str]] = {}
    for row in ps.list_library_pipelines(db):
        owner, params, _pis = _requirements(db, row["pipeline_id"])
        if owner is None:
            continue
        for name in params:
            users.setdefault(name, set()).add(owner["library"])
    return {name: sorted(libs) for name, libs in users.items()}


def _use(db, use_id: str) -> dict:
    from scistack_gui.stores import pipeline_store as ps

    use = next((u for u in ps.get_pipeline_uses(db) if u["use_id"] == use_id), None)
    if use is None:
        raise ValueError(f"no placement {use_id!r}")
    return use


def _closure(db, pipeline_id: str) -> list[str]:
    from scistack_gui.services.portability_service import _closure_pipeline_ids

    return _closure_pipeline_ids(db, pipeline_id)


def _own_step_values(db, child_pipeline_id: str) -> list[dict]:
    """The step values ONE placement owns: those on its submodule's own
    canvas. A submodule placed inside it is a placement of its own, listed
    on its own, holding its own values in its own binding: one owner per
    knob. Until 2026-11-19 this read the whole closure, so once local
    placements were listed (stage E) the outer ``analysis`` showed
    ``filter_emg.gain`` of the ``emg`` placed inside it, twice-owned
    (test_the_project_view_lists_nested_placements)."""
    return unwired_step_values(db, [child_pipeline_id])


def tunables(db, use_id: str) -> dict:
    """What a recipient can tune on ONE placement of a submodule (E1),
    composed from the owners, storing nothing (O23). Library or local alike
    (2026-11-18 parity): a local one has ``library`` None and no library
    defaults, so a Parameter's source is ``project`` or ``missing``:

    * ``parameters``: the project-level Parameters it needs, with the
      project's value and whether that is still the library default;
    * ``path_inputs``: its PathInputs, with whether a root folder is still
      needed (D2);
    * ``step_values``: function arguments on its own canvas no Parameter feeds (``key`` =
      ``"<fn label>.<input>"``), with this placement's value (its binding,
      O21) or a Parameter it was pointed at (E5);
    * ``key_map``: this placement's schema-key mapping."""
    from scidb.project.library import read_library

    from scistack_gui.stores import pipeline_store as ps
    from scistack_gui.project import registry
    from scistack_gui.domain.graph_builder import path_input_display
    from scistack_gui.services.path_input_service import unset_folders

    use = _use(db, use_id)
    child = use["child_pipeline_id"]
    owner, params, pis = _requirements(db, child)
    if owner is None:
        logger.info("[library_service] tunables %s: local submodule %s (no library owner)",
                    use_id, child)
    defaults = read_library(owner["library"]).parameter_defaults if owner else {}
    have_params = registry.get_parameters_registry()
    have_pis = registry.get_path_inputs_registry()
    binding = dict(use.get("binding") or {})
    overrides = dict(binding.get("params") or {})

    parameters = []
    for name in sorted(params):
        p = have_params.get(name)
        value = list(p.values) if p is not None else None
        default = defaults.get(name)
        source = "missing" if p is None else (
            "library default" if default is not None and value == list(default) else "project"
        )
        parameters.append({"name": name, "value": value, "source": source})
    path_inputs = []
    for name in sorted(pis):
        obj = have_pis.get(name)
        d = path_input_display(obj) if obj is not None else {"template": None, "root_folder": None}
        root = d.get("root_folder") or None
        path_inputs.append({"name": name, "template": d.get("template"), "root_folder": root,
                            "needs_root": obj is not None and bool(unset_folders(obj))})
    step_values = []
    for sv in _own_step_values(db, child):
        key = f"{sv['label']}.{sv['input']}"
        held = overrides.get(key, sv["default"])
        ref = held.get("parameter") if isinstance(held, dict) else None
        if ref is not None:
            p = have_params.get(ref)
            value = (list(p.values)[0] if p is not None and len(list(p.values)) == 1
                     else (list(p.values) if p is not None else None))
        else:
            value = held
        step_values.append({"key": key, "value": value, "default": sv["default"],
                            "parameter": ref})
    out = {
        "use_id": use_id,
        "pipeline_id": child,
        "library": owner["library"] if owner else None,
        "parameters": parameters,
        "path_inputs": path_inputs,
        "step_values": step_values,
        "key_map": dict(binding.get("key_map") or {}),
    }
    logger.debug("[library_service] tunables %s: %s", use_id, out)
    return out


def project_tunables(db) -> list[dict]:
    """E2: one row per placement of a submodule (library or local) anywhere
    in the project, nested ones included -- ``{"use_id", "path", ...tunables}``,
    ``path`` = pipeline names from the top. View only: edits go through the
    placement (:func:`set_step_value`), the one owner of its values."""
    from scistack_gui.stores import pipeline_store as ps

    pipelines = {p["pipeline_id"]: p["name"] for p in ps.list_all_pipelines(db)}
    uses = ps.get_pipeline_uses(db)
    children = {u["child_pipeline_id"] for u in uses}
    tops = [pid for pid in pipelines if pid not in children]
    path_of: dict[str, list[str]] = {}
    todo = [(pid, [pipelines[pid]]) for pid in sorted(tops)]
    while todo:
        pid, path = todo.pop(0)
        for u in uses:
            if u["parent_pipeline_id"] != pid or u["use_id"] in path_of:
                continue
            child_path = [*path, pipelines.get(u["child_pipeline_id"], u["child_pipeline_id"])]
            path_of[u["use_id"]] = child_path
            todo.append((u["child_pipeline_id"], child_path))
    rows = []
    for u in uses:
        rows.append({**tunables(db, u["use_id"]),
                     "path": path_of.get(u["use_id"], [pipelines.get(u["child_pipeline_id"], "")])})
    rows.sort(key=lambda r: r["path"])
    logger.info("[library_service] project tunables: %d placement(s)", len(rows))
    return rows


def _step_value_keys(db, use: dict) -> set[str]:
    return {f"{sv['label']}.{sv['input']}"
            for sv in _own_step_values(db, use["child_pipeline_id"])}


def set_step_value(db, use_id: str, key: str, value) -> dict:
    """E3: this placement's value for step value *key* (``"fn.param"``,
    the scidb ``PipelineBinding`` key, O22), written to its binding (O21).
    The next run of the placement uses it."""
    from scistack_gui.stores import pipeline_store as ps

    use = _use(db, use_id)
    if key not in _step_value_keys(db, use):
        raise ValueError(f"{key!r} is not a step value of this placement")
    binding = dict(use.get("binding") or {})
    params = dict(binding.get("params") or {})
    old = params.get(key)
    params[key] = value
    binding["params"] = params
    ps.update_use_binding(db, use_id, binding)
    logger.info("[library_service] tunables %s: %s %r -> %r", use_id, key, old, value)
    return {"ok": True, **tunables(db, use_id)}


def promote_step_value(db, use_id: str, key: str, parameter: str) -> dict:
    """E5 "Make this a Parameter": a project Parameter *parameter* holding
    the step value's current value, and the placement pointed at it -- a
    REFERENCE in the binding, never a copy of the value (O21). Editing the
    Parameter then changes this placement."""
    from scistack_gui.stores import pipeline_store as ps
    from scistack_gui.project import registry
    from scistack_gui.services.parameter_service import create_parameter

    use = _use(db, use_id)
    current = next((sv for sv in tunables(db, use_id)["step_values"] if sv["key"] == key), None)
    if current is None:
        raise ValueError(f"{key!r} is not a step value of this placement")
    if parameter not in registry.get_parameters_registry():
        value = current["value"]
        result = create_parameter(parameter, value if isinstance(value, list) else [value])
        if not result.get("ok", True):
            raise ValueError(result.get("error") or f"could not declare {parameter}")
    binding = dict(_use(db, use_id).get("binding") or {})
    params = dict(binding.get("params") or {})
    params[key] = {"parameter": parameter}
    binding["params"] = params
    ps.update_use_binding(db, use_id, binding)
    logger.info("[library_service] tunables %s: %s now follows Parameter %s", use_id, key, parameter)
    return {"ok": True, **tunables(db, use_id)}


def resolved_binding_params(params: "dict | None", values) -> dict:
    """A binding's ``params`` as the backend binds them: a Parameter
    REFERENCE (``{"parameter": name}``, E5) becomes the project's Parameter
    holding the values its tab uses (*values*, ``domain.parameter_values``; an
    ``EachOf``, so each runs); plain values pass through."""
    from scistack_gui.domain.parameter_values import ParameterValueError

    out = {}
    for key, value in (params or {}).items():
        if isinstance(value, dict) and "parameter" in value:
            name = value["parameter"]
            if name not in values.declared:
                raise ValueError(
                    f"step value {key} follows the Parameter {name!r}, "
                    "which this project does not declare"
                )
            if problem := values.problem(name):
                raise ParameterValueError(f"step value {key}: {problem}")
            values.log(f"step value {key}", name)
            out[key] = values.parameter(name)
        else:
            out[key] = value
    return out


def missing_roots(db, pipeline_id: str) -> list[str]:
    """D2: the PathInputs a library pipeline in *pipeline_id*'s closure
    reads whose data folder is not set here yet (a library carries templates,
    never where one project's files are)."""
    from scistack_gui.stores import pipeline_store as ps
    from scistack_gui.project import registry
    from scistack_gui.services.path_input_service import unset_folders

    pis = registry.get_path_inputs_registry()
    out = set()
    for pid in _closure(db, pipeline_id):
        if ps.library_owner(db, pid) is None:
            continue
        for meta in ps.get_manual_nodes(db, pid).values():
            if meta.get("type") != "pathInputNode":
                continue
            obj = pis.get(meta.get("label"))
            if obj is not None and unset_folders(obj):
                out.add(meta["label"])
    return sorted(out)
