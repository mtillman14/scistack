"""
The one owner of SciStack's FILE FORMAT for shared things: a plain zip
holding ``manifest.json`` plus one folder per section, with every file's
SHA-256 listed in the manifest and checked on reading.

Two consumers, one format:

* ``.sciproject`` -- a whole project (``scidb.project.bundle``);
* ``.scimodule`` -- one library folder (``scidb.project.library.pack`` /
  ``unpack``).

Each consumer owns its own manifest fields, format version and extension;
this module owns the zip layout, the hashes, the safe-path rule and the
version refusal, so the two cannot drift apart.
"""

from __future__ import annotations

import hashlib
import json
import zipfile
from pathlib import Path

from scistacklog import Log

MANIFEST = "manifest.json"


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def check_safe(archive_path: Path, rel: str, error: type = ValueError) -> None:
    """Refuse a member path that would land outside the target folder
    (absolute, a drive, or a ``..`` part): archive paths become files on disk."""
    parts = rel.replace("\\", "/").split("/")
    if rel.startswith(("/", "\\")) or (len(rel) > 1 and rel[1] == ":") or ".." in parts:
        raise error(f"{archive_path}: unsafe path in archive: {rel!r}")


def section_hashes(sections: "dict[str, dict[str, bytes]]") -> dict:
    """The manifest's ``sections`` value: ``{section: {"files": {rel: sha256}}}``."""
    return {
        name: {"files": {rel: sha256(data) for rel, data in sorted(files.items())}}
        for name, files in sections.items()
    }


def write_archive(out_path: Path, manifest: dict, sections: "dict[str, dict[str, bytes]]") -> Path:
    """Write *manifest* (which must already carry :func:`section_hashes`) and
    *sections* to *out_path*, atomically (a ``.tmp`` then a rename)."""
    out_path = Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = out_path.with_name(out_path.name + ".tmp")
    with zipfile.ZipFile(tmp, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(MANIFEST, json.dumps(manifest, indent=2, sort_keys=True))
        for name, files in sections.items():
            for rel, data in sorted(files.items()):
                zf.writestr(f"{name}/{rel}", data)
    tmp.replace(out_path)
    Log.info(
        f"[archive] wrote {out_path}: sections {sorted(sections)}, "
        f"{sum(len(f) for f in sections.values())} file(s), {out_path.stat().st_size} bytes"
    )
    return out_path


def read_archive(
    path: "Path | str",
    *,
    format_version: int,
    what: str,
    error: type = ValueError,
) -> "tuple[dict, dict[str, dict[str, bytes]]]":
    """Open and check an archive: format version, every listed file present
    with the hash the manifest recorded, nothing unlisted. Returns
    ``(manifest, {section: {rel: bytes}})``. *what* names the kind of file in
    refusals ("SciStack project", "SciStack library file"); *error* is the
    consumer's exception class."""
    path = Path(path)
    try:
        zf = zipfile.ZipFile(path)
    except (zipfile.BadZipFile, FileNotFoundError, IsADirectoryError) as e:
        raise error(f"{path} is not a {what}: {e}") from e
    with zf:
        names = set(zf.namelist())
        if MANIFEST not in names:
            raise error(f"{path} has no {MANIFEST}; it is not a {what}")
        manifest = json.loads(zf.read(MANIFEST))
        version = manifest.get("format_version")
        if version != format_version:
            raise error(
                f"{path} is {what} format {version!r}; this SciStack reads format "
                f"{format_version}. Re-export it with an up-to-date SciStack."
            )
        sections: dict[str, dict[str, bytes]] = {}
        listed = {MANIFEST}
        for name, info in (manifest.get("sections") or {}).items():
            files: dict[str, bytes] = {}
            check_safe(path, name, error)
            for rel, digest in (info.get("files") or {}).items():
                check_safe(path, rel, error)
                member = f"{name}/{rel}"
                listed.add(member)
                if member not in names:
                    raise error(f"{path}: {member} is listed but missing")
                data = zf.read(member)
                if sha256(data) != digest:
                    raise error(f"{path}: {member} does not match its recorded hash")
                files[rel] = data
            sections[name] = files
        unlisted = sorted(n for n in names - listed if not n.endswith("/"))
        if unlisted:
            raise error(f"{path}: files not in the manifest: {unlisted[:5]}")
    Log.info(f"[archive] read {path} ({what}): sections {sorted(sections)}")
    return manifest, sections
