# Plan: colour each layer with its own hex code (2026-12-09)

Goal (user): each layer, driven by a different variable, can be coloured on
its own with user-specified hex codes.

## Findings (probes, before any change)
- The backend already paints layers by `Variant` when `spec.color` is None, in
  own or shared panels. `PlotSpec.colors["Variant"]` pins reach plotly,
  matplotlib and codegen. `layout.meta.colorable` lists each layer, so
  Appearance › Colours already offers a hex box per layer.
- The gap was the GUI: Figure › Colour by said "Nothing" when the layers were
  coloured, and nothing warned that colouring by a schema key replaces the
  layer colours.

## Changes (80/20, no new spec field)
1. `layers.ts`: `automaticColourLabel` (from `colorable`, never guessed) and
   `layerColourNote`; tests in `layers.test.ts`.
2. `FigureGroup.tsx`: the empty Colour by option reads "Automatic: Variant",
   plus the note.
3. `scistackplot/tests/test_layer_colors.py`: the pins reach every renderer and
   codegen, a single pin never moves another layer, and a chosen key replaces
   the layer colours.
4. Docs: `plot-layers-and-levels.md` ("Colouring each layer"), `plot-colors.md`.

## Not done
- A per-row colour field on `VariantSet` (it would be a second owner of mark
  colour; NOTE 4).
- An e2e step adding a second layer in the browser.
