"""
``scistack library list | add NAME | remove NAME | create | export | import |
copy | build``: the project's libraries from the terminal (portability Stage
10a; plan-library-fork-chain: ``create`` and ``copy`` write ``libs/<name>/``
and switch the project to it, through the same service the GUI calls;
plan-library-file-sharing: ``export`` writes a ``.scimodule`` and leaves the
project as it was (or, for a library the project authors, publishes into its
folder first); ``import`` unzips one into a folder, exactly as the GUI's
Export / Import).

The same owners as the GUI's Libraries list: ``config.add_package`` /
``remove_package`` (the ``packages`` list in scistack.toml) and
``scidb.project.library.read_library`` (what a library offers). Like the bundle
commands (``bundle_cli``), they live in the GUI package and ``scistack``
mounts them. Nothing is installed: a listed package that is not importable
is reported with what to do.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import sys
from pathlib import Path


def add_library_subparsers(sub: argparse._SubParsersAction) -> None:
    lib = sub.add_parser("library", help="List, add, remove, export or import the project's libraries.")
    lib.add_argument(
        "--project", type=Path, default=None,
        help="Project folder (default: the current directory).",
    )
    lib.add_argument("--json", action="store_true", help="Print the result as JSON.")
    cmds = lib.add_subparsers(dest="library_command")
    cmds.add_parser("list", help="Each listed library: schema keys, pipelines, MATLAB, problems.")
    add = cmds.add_parser("add", help="List an installed package as a library (scistack.toml packages).")
    add.add_argument("name", help="Its import name (e.g. gait_tools).")
    rm = cmds.add_parser("remove", help="Unlist a library (its pipelines stay on your canvases).")
    rm.add_argument("name")
    create = cmds.add_parser(
        "create",
        help="Share a submodule as a new library in libs/<name>/ (or publish a pipeline of a "
             "library this project authors); the project switches to it.",
    )
    create.add_argument("--from-submodule", required=True, metavar="NAME_OR_ID",
                        help="The submodule's name (or pipeline id when names repeat).")
    create.add_argument("--name", default=None, help="Library (import) name; default from the submodule's name.")
    create.add_argument("--db", default=None, help="Project database (default: as scistack export finds it).")
    export = cmds.add_parser(
        "export",
        help="Export a submodule as a library file (.scimodule). The project is left as it "
             "was (use `create` to turn the submodule into a library here); a pipeline of a "
             "library this project authors is published into its folder first.",
    )
    export.add_argument("--from-submodule", required=True, metavar="NAME_OR_ID",
                        help="The submodule's name (or pipeline id when names repeat).")
    export.add_argument("--name", default=None, help="Library (import) name; default from the submodule's name.")
    export.add_argument("--out", type=Path, required=True, help="The .scimodule file to write.")
    export.add_argument("--db", default=None, help="Project database (default: as scistack export finds it).")
    imp = cmds.add_parser(
        "import",
        help="Unzip a library file (.scimodule) into DIR/<name>/. Never replaces an existing "
             "folder; runs none of its code.",
    )
    imp.add_argument("file", type=Path, help="The .scimodule file.")
    imp.add_argument("--into", type=Path, required=True, metavar="DIR",
                     help="The folder to unzip into (the library lands in DIR/<name>/).")
    imp.add_argument("--add-to-modules", action="store_true",
                     help="Add DIR to scistack.toml modules when the project would not otherwise find it.")
    imp.add_argument("--db", default=None, help="Project database (for --add-to-modules).")
    build = cmds.add_parser("build", help="Build a library folder into a wheel (pip wheel, no deps).")
    build.add_argument("folder", type=Path, help="The library folder (holds pyproject.toml).")
    build.add_argument("--out", type=Path, default=None, help="Where the wheel goes (default: FOLDER/dist).")
    copy = cmds.add_parser(
        "copy",
        help="Make my own copy: copy an installed library as a library this project authors "
             "(libs/NEW/); its pipelines become editable and every placement switches to it.",
    )
    copy.add_argument("name", help="The installed library to copy.")
    copy.add_argument("--as", dest="new_name", required=True, metavar="NEW_NAME",
                      help="The new library's (import) name.")
    copy.add_argument("--db", default=None, help="Project database (default: as scistack export finds it).")
    lib.set_defaults(_library_cmd=dispatch)


def _listed(project: Path) -> list[str]:
    from scifor.project.config import project_config_at, read_scistack_section

    config = project_config_at(project)
    section = read_scistack_section(config) if config else {}
    return [p for p in (section or {}).get("packages", []) if isinstance(p, str)]


def _describe(project: Path) -> list[dict]:
    """The list rows. ``authored`` is derived the way ``scifor.project.names.
    authored_libraries`` derives it (listed, and its folder is
    ``libs/<name>/``); this command does not open the project."""
    from scidb.project.library import read_library
    from scifor.project.discovery import authored_library_dirs, ensure_authored_libraries_importable

    ensure_authored_libraries_importable(project)
    folders = dict(authored_library_dirs(project))
    authored = set(folders)
    out = []
    # Listed under packages, plus every library FOLDER the project can see
    # (used without a packages entry: scifor.project.names.library_packages).
    listed = _listed(project)
    for name in [*listed, *sorted(n for n in folders if n not in listed)]:
        top = name.split(".")[0]
        if importlib.util.find_spec(top) is None:
            out.append({"library": name, "installed": False, "pipelines": [], "schema_keys": None,
                        "matlab": False, "authored": top in authored,
                        "errors": [f"{top} is not importable from {sys.executable}"]})
            continue
        info = read_library(top)
        out.append({
            "library": name,
            "installed": True,
            "authored": top in authored,
            "folder": str(folders[top]) if top in folders else None,
            "derived_from": info.derived_from,
            "schema_keys": info.schema_keys,
            "pipelines": [p.name for p in info.pipelines],
            "matlab": info.matlab_dir is not None,
            "errors": info.errors,
        })
    return out


def _open_submodule(args: argparse.Namespace) -> "tuple[object, str, str]":
    """``(db, pipeline id, library name)`` for ``create`` / ``export``: the
    project opened WITH discovery (the generator needs the registry, as
    export does) and the submodule named by ``--from-submodule``."""
    from scidb.inspect.cli import CLIError, resolve_db_path

    from scistack_gui.stores import pipeline_store as ps
    from scistack_gui.headless import open_for_export
    from scistack_gui.services.library_authoring import share_defaults

    try:
        db_path, _ = resolve_db_path(args.db)
    except CLIError as e:
        raise ValueError(str(e)) from e
    db = open_for_export(db_path, project=args.project)
    wanted = args.from_submodule
    matches = [p for p in ps.list_all_pipelines(db) if wanted in (p["pipeline_id"], p["name"])]
    if not matches:
        raise ValueError(f"no submodule named {wanted!r}")
    if len(matches) > 1:
        raise ValueError(
            f"{len(matches)} pipelines are named {wanted!r}; pass one of their ids: "
            f"{[m['pipeline_id'] for m in matches]}"
        )
    pid = matches[0]["pipeline_id"]
    name = args.name or share_defaults(db, pid)["name"]
    return db, pid, name


def _create(args: argparse.Namespace) -> dict:
    from scistack_gui.services.library_authoring import share

    db, pid, name = _open_submodule(args)
    return share(db, pid, name).to_dict()


def _export(args: argparse.Namespace) -> dict:
    from scistack_gui.services.library_authoring import export_library

    db, pid, name = _open_submodule(args)
    return export_library(db, pid, name, args.out.resolve())


def _import(args: argparse.Namespace, project: Path) -> dict:
    """Unzip, then (asked) add the folder to ``modules``. The project is not
    opened: finding the library is the next open's job, as for any folder."""
    from scidb.project.library import unpack
    from scifor.project.discovery import authored_library_dirs, library_dir_conflicts, library_parent_in_scope

    into = args.into.resolve()
    report = unpack(args.file, into).to_dict()
    in_scope = library_parent_in_scope(project, into)
    added = None
    if not in_scope and args.add_to_modules:
        from scidb.inspect.cli import CLIError, resolve_db_path

        from scistack_gui.project.config import add_path

        try:
            db_path, _ = resolve_db_path(args.db)
        except CLIError as e:
            raise ValueError(str(e)) from e
        add_path(Path(db_path), into)
        added = str(into)
    used = str(dict(authored_library_dirs(project)).get(report["library"])) == report["folder"]
    warnings = []
    if not used and not in_scope and not added:
        warnings.append(
            f"{into} is not one of this project's code folders, so it does not use "
            f"{report['library']}; rerun with --add-to-modules, or add the folder yourself"
        )
    conflict = library_dir_conflicts(project).get(report["library"])
    if conflict:
        warnings.append(f"{report['library']} is now in {len(conflict)} folders: "
                        + ", ".join(map(str, conflict)) + "; neither is used until one is moved")
    return {"report": report, "used": used, "added_to_modules": added, "warnings": warnings}


def _print_report(report: dict) -> None:
    """The human-readable form of an ``AuthoringReport``."""
    verb = {"share": "shared", "publish": "published", "copy": "copied"}.get(report["action"], "wrote")
    what = f"'{report['pipeline']}'" if report.get("pipeline") else report.get("source")
    print(f"{verb} {what} as library {report['library']} at {report['folder']}")
    for old, new in report["functions"].items():
        print(f"  {old} -> {new}")
    for label in report["kept_labels"]:
        print(f"  from another library: {label}")
    for new, n in report["carried"].items():
        print(f"  results carried: {new} ({n} record(s), nothing re-run)")
    for x in report["not_carried"]:
        print(f"  not carried: {x['function']}: {x['reason']}")
    for key in report["step_values"]:
        print(f"  step value (no Parameter feeds it): {key}")
    if report["dependencies"]:
        print(f"  depends on: {', '.join(report['dependencies'])}")
    for w in report["warnings"]:
        print(f"  warning: {w}", file=sys.stderr)
    print(f"to import it from your own scripts: {report['install']}")


def dispatch(args: argparse.Namespace) -> int:
    from scistack_gui.project.config import add_package, remove_package

    project = (args.project or Path.cwd()).resolve()
    cmd = getattr(args, "library_command", None) or "list"
    if cmd == "build":
        from scidb.project.environment import build_wheel

        try:
            wheel = build_wheel(args.folder, args.out or (args.folder / "dist"))
        except (RuntimeError, OSError) as e:
            if args.json:
                print(json.dumps({"ok": False, "error": str(e)}))
            else:
                print(f"Error: {e}", file=sys.stderr)
            return 1
        if args.json:
            print(json.dumps({"ok": True, "wheel": str(wheel)}))
        else:
            print(f"built {wheel}")
        return 0
    if cmd == "copy":
        from scidb.inspect.cli import CLIError, resolve_db_path

        from scistack_gui.headless import open_for_export
        from scistack_gui.services.library_authoring import copy

        try:
            db_path, _ = resolve_db_path(args.db)
            db = open_for_export(db_path, project=args.project)
            report = copy(db, args.name, args.new_name).to_dict()
        except (CLIError, ValueError, OSError) as e:
            if args.json:
                print(json.dumps({"ok": False, "error": str(e)}))
            else:
                print(f"Error: {e}", file=sys.stderr)
            return 1
        if args.json:
            print(json.dumps({"ok": True, "report": report}))
            return 0
        _print_report(report)
        return 0
    if cmd in ("export", "import"):
        try:
            out = _export(args) if cmd == "export" else _import(args, project)
        except (ValueError, OSError) as e:
            if args.json:
                print(json.dumps({"ok": False, "error": str(e)}))
            else:
                print(f"Error: {e}", file=sys.stderr)
            return 1
        if args.json:
            print(json.dumps({"ok": True, **out}, default=str))
        elif cmd == "export":
            _print_report(out["report"])
            f = out["file"]
            print(f"saved {f['path']} ({len(f['files'])} file(s), {f['bytes']} bytes)")
        else:
            r = out["report"]
            print(f"imported {r['library']} into {r['folder']} ({len(r['files'])} file(s))")
            if out["added_to_modules"]:
                print(f"added {out['added_to_modules']} to modules")
            print("the project uses it" if out["used"] else "the project does not use it yet")
            for w in out["warnings"]:
                print(f"warning: {w}", file=sys.stderr)
        return 0
    if cmd == "create":
        try:
            report = _create(args)
        except (ValueError, OSError) as e:
            if args.json:
                print(json.dumps({"ok": False, "error": str(e)}))
            else:
                print(f"Error: {e}", file=sys.stderr)
            return 1
        if args.json:
            print(json.dumps({"ok": True, "report": report}))
            return 0
        _print_report(report)
        return 0
    try:
        if cmd == "add":
            add_package(None, args.name, project=project)
        elif cmd == "remove":
            from scifor.project.discovery import authored_library_dirs

            folder = dict(authored_library_dirs(project)).get(args.name.split(".")[0])
            if folder is not None:
                raise ValueError(
                    f"{args.name} is used because its folder is at {folder}; to stop using it, "
                    "move that folder out of this project's code folders (or delete it)"
                )
            remove_package(None, args.name, project=project)
    except (ValueError, FileNotFoundError, OSError) as e:
        if args.json:
            print(json.dumps({"ok": False, "error": str(e)}))
        else:
            print(f"Error: {e}", file=sys.stderr)
        return 1
    libraries = _describe(project)
    if args.json:
        print(json.dumps({"ok": True, "libraries": libraries}))
        return 0
    if cmd == "add":
        print(f"listed {args.name} in {project / 'scistack.toml'}")
    elif cmd == "remove":
        print(f"unlisted {args.name}")
    if not libraries:
        print("no libraries listed")
    for lib in libraries:
        status = "" if lib["installed"] else "  (NOT INSTALLED)"
        mine = f"  (library folder: {lib['folder']})" if lib.get("folder") else ""
        print(f"{lib['library']}{status}{mine}")
        if lib["schema_keys"]:
            print(f"  schema: {', '.join(lib['schema_keys'])}")
        for p in lib["pipelines"]:
            print(f"  pipeline: {p}")
        if lib["matlab"]:
            print("  MATLAB functions: yes")
        for e in lib["errors"]:
            print(f"  problem: {e}")
    if any(not lib["installed"] for lib in libraries):
        print(f"Install missing libraries into this Python: {sys.executable} -m pip install ...")
    return 0
