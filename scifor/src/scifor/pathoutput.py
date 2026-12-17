"""Output-path template input for for_each.

Unlike :class:`~scifor.pathinput.PathInput` — which *locates existing input
files* by substituting metadata into a template and walking the filesystem
(discovery, regex matching, per-combo loading) — ``PathOutput`` is a pure
*output* path template. It substitutes the current combo's metadata and the
current ``for_columns`` column into a template and hands the resolved path to
the function as a plain argument. There is no discovery, no regex, no file
reading, and no ``.load`` — the function decides what to write where.
"""

import json
import re
from pathlib import Path
from typing import Any

# Token replaced with the current for_columns column name. Resolution is a
# literal str.replace (not str.format) so any *other* braces in the path
# (e.g. regex quantifiers a downstream consumer might use) pass through.
COLUMN_TOKEN = "{ColName}"

# Token replaced with the PathOutput's own name, so a template such as
# ``plots/{name}/{subject}.png`` gives every named output its own folder.
NAME_TOKEN = "{name}"


def validate_path_output_name(name: Any) -> str:
    """*name* as a PathOutput name, or ``TypeError``/``ValueError``.

    THE one rule (constructor, MATLAB bridge, GUI). The name is the output's
    IDENTITY, exactly as a PathInput's name is (2026-12-03, clean break: no
    default and no fallback to the template). The message is the migration
    guide.
    """
    if name is None:
        raise TypeError(
            "PathOutput requires name=, e.g. "
            "PathOutput('plots/{name}/{subject}.png', name='step_length'). The "
            "name is the output's identity (which figure or report this is); the "
            "template is only where the file goes."
        )
    if not isinstance(name, str) or not name.strip():
        raise ValueError(
            f"PathOutput name must be a non-empty string, got {name!r}. Example: "
            "PathOutput('plots/{name}/{subject}.png', name='step_length')."
        )
    if name != name.strip():
        raise ValueError(f"PathOutput name {name!r} has leading/trailing whitespace")
    return name


#: A file extension at the end of a template. Letters first, so the ".5" of
#: "cutoff_0.5" is not one.
_EXTENSION = re.compile(r"\.([A-Za-z][A-Za-z0-9]*)$")


def validate_file_formats(formats: Any) -> "tuple[str, ...]":
    """*formats* as lower-case extensions without a dot, each once, PNG first
    when it is one of them. The first is the PRIMARY file: the path the
    function is handed and the one that is recorded."""
    if formats is None:
        return ()
    if isinstance(formats, str):
        formats = [formats]
    out: list[str] = []
    for fmt in formats:
        text = str(fmt).strip().lower().lstrip(".")
        if not re.fullmatch(r"[a-z][a-z0-9]*", text):
            raise ValueError(
                f"PathOutput formats must be file types such as 'png', 'svg' or 'eps', got {fmt!r}"
            )
        if text not in out:
            out.append(text)
    return tuple(sorted(out, key=lambda f: f != "png"))


def template_format(template: "str | Path") -> "str | None":
    """The file type *template* itself names (``"png"``), or None."""
    found = _EXTENSION.search(str(template))
    return found.group(1).lower() if found else None


def path_output_key(name: str) -> str:
    """The identity key of the PathOutput named *name* — what
    :meth:`PathOutput.to_key` returns. Path-free, like ``path_input_key``."""
    return json.dumps({"__type": "PathOutput", "name": name})


class PathOutput:
    """
    Resolve an output-path template from iteration metadata and the current column.

    Used as a constant input to ``for_each``: on each call the template is
    resolved and the function receives the finished path. Two substitution
    sources, both literal ``str.replace``:

    - **Combo metadata** — every ``{key}`` matching a metadata name for the
      current combo is replaced (e.g. ``{subject}``, ``{session}``). Keys not
      present in the combo are left untouched.
    - **Current column** — the token ``{ColName}`` is replaced with the name of
      the column currently being processed inside a ``for_columns`` iteration.
      Using ``{ColName}`` requires at least one iterate input; for_each raises if
      there is none.

    Because substitution covers *every* combo-metadata key, higher layers can
    supply additional placeholder values by adding keys to the combo: scidb
    uses this to resolve branch_param placeholders (``{low_hz}``,
    ``{bandpass.low_hz}``, ``{variant}``) so each pipeline-variant group gets
    its own artifact path. scifor itself needs no knowledge of them.

    The result keeps the template's type: a ``Path`` in yields a ``Path`` out, a
    ``str`` yields a ``str``.

    The **name** (keyword-only, required) is the output's identity, mirroring
    ``PathInput(template, name=...)``: ``to_key()`` is the name alone, so
    moving the output folder or changing machines changes no id. A ``{name}``
    token in the template resolves to it.

    ``formats`` (keyword-only) are the file types to write, e.g.
    ``["png", "svg"]``: one file each, the same path but for the extension,
    which replaces the template's. Empty: the template's own extension. Like
    the template, they are not identity. scidb writes the files for a ``plot_``
    function that returns its figure (:meth:`files` lists them); any other
    function is only handed the first one's path.

    Example:
        for_each(
            anova2way,
            inputs={
                "data": ColumnSelection(means_df, columns=[], iterate=True),
                "data_column": ColName,
                "filename": PathOutput(
                    root / "{subject}_{ColName}_anova2way.pdf", name="anova2way"
                ),
            },
            subject=[1, 2],
        )
    """

    def __init__(
        self, template: "str | Path", *, name: "str | None" = None, formats: Any = None
    ):
        """
        Args:
            template: The output path template, a ``str`` or ``pathlib.Path``
                containing ``{metadata_key}``, ``{name}`` and/or ``{ColName}``
                placeholders.
            name: Required. The output's identity (see the class docstring).
                ``None`` is accepted by the signature only so the error can
                carry an example instead of Python's bare "missing argument".
            formats: File types to write (see the class docstring).
        """
        if not isinstance(template, (str, Path)):
            raise TypeError(
                f"PathOutput template must be a str or pathlib.Path, "
                f"got {type(template).__name__}"
            )
        self.name: str = validate_path_output_name(name)
        self.template = template
        self.formats: tuple[str, ...] = validate_file_formats(formats)
        self.__name__ = repr(self)

    def with_template(self, template: "str | Path") -> "PathOutput":
        """The same output at another location. THE way to rewrite a template:
        everything else the output carries stays."""
        return PathOutput(template, name=self.name, formats=self.formats)

    def files(self, path: "str | Path") -> list[str]:
        """Every file written for *path*, a path :meth:`resolve` returned,
        which comes first."""
        text = str(path)
        if not self.formats:
            return [text]
        stem = text[: -len(self.formats[0])]  # resolve() put it there
        return [stem + fmt for fmt in self.formats]

    def to_key(self) -> str:
        """The IDENTITY of this PathOutput: its name, as a JSON string.
        Deliberately path-free (the template is only a location)."""
        return path_output_key(self.name)

    @property
    def has_column_token(self) -> bool:
        """True if the template references the current ``for_columns`` column."""
        return COLUMN_TOKEN in str(self.template)

    def resolve(
        self, metadata: "dict[str, Any] | None" = None, column: "str | None" = None
    ) -> "Path | str":
        """Resolve the template for the current combo (and column, if iterating).

        Args:
            metadata: The current combo's metadata; each ``{key}`` is replaced
                with ``str(value)``. Missing keys are left untouched.
            column: The current ``for_columns`` column name. When given, the
                ``{ColName}`` token is replaced with it.

        Returns:
            The resolved path — a ``Path`` if the template was a ``Path``, else
            a ``str``.
        """
        resolved = str(self.template)
        if self.formats:
            # On the template, before any value with a dot in it is filled in.
            resolved = f"{_EXTENSION.sub('', resolved)}.{self.formats[0]}"
        resolved = resolved.replace(NAME_TOKEN, self.name)
        if metadata:
            for key, value in metadata.items():
                resolved = resolved.replace("{" + str(key) + "}", str(value))
        if column is not None:
            resolved = resolved.replace(COLUMN_TOKEN, column)
        # A relative result goes under the project's [outputs] folder when one
        # is stated (scifor.project.outputs — the one owner). Unset: unchanged.
        from scifor.project.outputs import under_output_folder

        return under_output_folder(
            Path(resolved) if isinstance(self.template, Path) else resolved
        )

    def __repr__(self) -> str:
        formats = f", formats={list(self.formats)!r}" if self.formats else ""
        return f"PathOutput({self.template!r}, name={self.name!r}{formats})"
