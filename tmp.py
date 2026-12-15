I am disappointed in your attempts so far to produce a PlotStudio UI that aligns with the needs of my intended audience of scientific users. I would like you to please generate an artifact showing a mockup of the UI I'm describing below so I can check that you are understanding the goal and implementing it correctly.

Here's the design I'm thinking of. All of this is in the left plot settings sidebar. There are three sections. From the top down:
1. A scrollable listbox with checkboxes in it. This is the main list of layers included in the current PlotStudio session's figure. Each entry in the listbox is one layer of the plot. Unchecking the layer hides it from the plot (while leaving all settings unchanged), while all checked layers are shown.
"Layer" definition: One plotting function, the inputs to that function, and settings that are specific to that plot's visuals. Similar to ggplot2's workflow, plots will be constructed by layering plotting functions on the same figure. The order of the layers can be changed by clicking and dragging to rearrange the order in the listbox. Plots will render layers top to bottom as ordered in the listbox.

2. Below the "Layers" listbox are all of the layer-specific settings. These settings update based on which layer is currently selected (was most recently clicked on, excluding checking/unchecking) in the listbox. These settings include (but are not limited to): 
- The plotting function (both built-in plot types and custom plotting functions)
- The schema key level to feed the data into the plotting function
- The input(s) to the plotting function, including variant selection
- Layer-specific settings, e.g. line thickness for a line plot, scatter point size for a scatter plot, color (many plot types will have color as a common setting, but remember that color is still a layer-specific setting), whatever other layer-specific settings may be appropriate.
NOTE: For custom plotting functions, there really won't be layer-specific settings, because those settings will all need to be set within the function body.

3. Below all of the layer-specific settings are all of the figure-level settings:
- font sizes
- tick labels/orientations
- axis labels
- axis titles
- axis limits (by schema key combination, or manually, same as now)
- etc.