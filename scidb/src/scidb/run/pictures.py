"""Did a redraw change the picture? A fingerprint per saved figure.

A stamp says which record a file belongs to, nothing about what is drawn
(user decision D2, 2026-12-26). The fingerprint is taken the moment a figure is
written, because the next combination may write to the same file (12 figures of
``plot_6MWT_distance_with_CI`` went to 2 files); a stamp is only added once
every figure is drawn. It goes into the file's stamp (``picture``) and into
``_figure_picture``, one row per save, which is what is compared: the earlier
file is usually overwritten by the redraw.

What is hashed (the kind is part of the fingerprint; two kinds never compare):

* ``png``: the decompressed image data and what it needs to be read, leaving
  out text and time chunks. Works for a MATLAB or self-saved PNG too.
* ``px``: the drawn pixels, for a matplotlib figure saved in another type. An
  SVG, PDF or EPS has other bytes on every save.
* none: another type and no figure to draw. "Can't tell".

A picture may change with nothing in the data changed (another matplotlib,
random jitter). It never makes a figure out of date.
"""

from __future__ import annotations

import hashlib
import time
import zlib
from collections import deque
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable

from scidb.model.log import Log

#: Dots per inch of the pixels hashed for a type that has none.
_DPI = 100

#: ``{file: fingerprints in the order drawn}`` of the run going on.
_drawn: "dict[str, deque]" = {}
_spent = [0.0]


def start_run() -> None:
    """Forget what an earlier run drew and never saved."""
    _drawn.clear()
    _spent[0] = 0.0


def note_picture(path: Any, *more: Any, figure: Any = None) -> None:
    """Take the fingerprint of the figure just written to *path* (and *more*,
    its other file types). Never raises: a figure is not lost over it."""
    t0 = time.perf_counter()
    try:
        found = next(
            (f for p in (path, *more) if (f := _png_fingerprint(Path(str(p))))), None
        ) or _pixel_fingerprint(figure)
    except Exception as e:
        Log.warn(f"[picture] {path}: no fingerprint: {type(e).__name__}: {e}")
        found = None
    _drawn.setdefault(str(path), deque()).append(found)
    _spent[0] += time.perf_counter() - t0


def take_picture(path: str) -> "str | None":
    """The fingerprint of the next figure saved to *path*: figures are saved
    in the order they were drawn."""
    waiting = _drawn.get(str(path))
    return waiting.popleft() if waiting else None


def _png_fingerprint(path: Path) -> "str | None":
    from scidb.artifact_stamp import png_image_data

    if path.suffix.lower() != ".png" or not path.is_file():
        return None
    head, packed = png_image_data(path.read_bytes())
    if not packed:
        return None
    return "png:" + hashlib.sha256(head + zlib.decompress(packed)).hexdigest()[:32]


def _pixel_fingerprint(figure: Any) -> "str | None":
    if figure is None or not hasattr(figure, "savefig"):
        return None
    import io

    raw = io.BytesIO()
    figure.savefig(raw, format="rgba", dpi=_DPI)
    return "px:" + hashlib.sha256(raw.getvalue()).hexdigest()[:32]


def store_picture(duck, record_id: str, fingerprint: "str | None") -> None:
    """One row for this save. *fingerprint* None: can't tell."""
    from scidb.store.tables import FIGURE_PICTURE

    duck.execute(
        f"INSERT INTO {FIGURE_PICTURE.name} (record_id, saved_at, fingerprint) VALUES (?, ?, ?) "
        "ON CONFLICT (record_id, saved_at) DO NOTHING",
        [record_id, datetime.now().isoformat(), fingerprint],
    )


def log_run(function_name: str, n: int) -> None:
    if n:
        Log.info(f"[picture] {function_name}: {n} fingerprint(s) made in {_spent[0] * 1000:.0f} ms")


def pictures_changed(duck, pairs: "Iterable[tuple[str, str]]", before: str) -> "dict[tuple[str, str], bool | None]":
    """``{(earlier record, new record): changed?}`` for a run that started at
    *before* (the clock of ``_record_save.timestamp``): the last picture of the
    earlier record saved before it, against the first of the new one saved in
    it. None: one of the two has no fingerprint, or they are of two kinds."""
    from scidb.store.tables import FIGURE_PICTURE

    pairs = list(dict.fromkeys(pairs))
    if not pairs or not duck.table_exists(FIGURE_PICTURE.name):
        return dict.fromkeys(pairs)
    rows = duck.fetchall(
        f"""
        WITH p AS (SELECT unnest(?::VARCHAR[]) AS a, unnest(?::VARCHAR[]) AS b),
        was AS (SELECT record_id, arg_max(COALESCE(fingerprint, ''), saved_at) AS f
                FROM {FIGURE_PICTURE.name} WHERE saved_at < ? GROUP BY record_id),
        now AS (SELECT record_id, arg_min(COALESCE(fingerprint, ''), saved_at) AS f
                FROM {FIGURE_PICTURE.name} WHERE saved_at >= ? GROUP BY record_id)
        SELECT p.a, p.b,
               CASE WHEN split_part(was.f, ':', 1) = split_part(now.f, ':', 1) AND was.f <> ''
                    THEN was.f <> now.f END
        FROM p LEFT JOIN was ON was.record_id = p.a LEFT JOIN now ON now.record_id = p.b
        """,  # noqa: S608
        [[a for a, _b in pairs], [b for _a, b in pairs], before, before],
    )
    out = {(a, b): changed for a, b, changed in rows}
    said = list(out.values())
    Log.info(
        f"[picture] {len(said)} compared: {said.count(False)} same, {said.count(True)} changed, "
        f"{said.count(None)} not comparable"
    )
    return out
