"""The plot spec and its data model: PlotSpec, LongTable, roles, capability, presets, restore."""

#: The ``StyleOptions`` text fields a canvas instance may set per figure
#: (Parameter edges on a plot node). THE owner: the endpoint generator
#: (``scistackplotdb.figure_endpoint``) declares exactly these display-only,
#: and the GUI shows exactly these read-only when the canvas sets them.
#: docs/claude/display-only-parameters.md.
CANVAS_TEXT_FIELDS: tuple[str, ...] = ("title", "x_label", "y_label")
