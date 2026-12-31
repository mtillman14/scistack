# Process: The Canvas

The canvas is where you build and run your pipeline. Each processing step is a **function**, each kind of data is a **variable**, and arrows show what feeds into what. The whole analysis fits on one screen, and every step is coloured by whether its results are up to date.

The canvas shows the steps but doesn't hold your science. Your functions are ordinary Python or MATLAB files in your project, and your data lives in the project's database. The canvas connects the two: it says which data goes into which function and where the results are saved.

/// info | 📷 Screenshot
**Show:** a small finished pipeline (a path input → a loader function → a variable → a processing function → a variable), all nodes green, sidebar showing the palette.
///

## A tour of the window

| Area | What it's for |
|---|---|
| **Header** (top) | The database name, and buttons for the whole project: **🔄 Refresh Code**, **📄 Report**, **▦ Data**, **Schema keys…** and **⋯** (more: **⟳ Restart Python**, **📁 Paths…**, **⇧ Export project…**, **✓ Verify reproduction…**, **Clear data…**, **🐞 Report bug…**). Your schema keys are listed on the right. |
| **Tabs** (under the header) | One tab per open pipeline. Each is its own canvas, with a **Description** line for what it is for. **×** closes the tab; nothing is deleted. |
| **Left panel** | **Pipelines** lists every pipeline, open and closed. **Runs**, **Data** and **Steps** show what has run and what you have. In VS Code it is the SciStack icon in the Activity Bar. |
| **Canvas** (centre) | Your pipeline. Drag to move around, scroll to zoom. |
| **Sidebar** (right) | When nothing is selected, the **palette**: everything you can add to the canvas. When you click a node, that node's **settings**. Drag its left edge to make it wider. |
| **Runs dock** (bottom-left) | The status of every run. Click it to see progress, failures and messages. |

/// info | 📷 Screenshot
**Show:** the full window with each of the six areas labelled.
///

**🔄 Refresh Code** re-reads your Python and MATLAB files. Click it after you edit a function or add a new file, so the canvas sees the change. **⋯ → ⟳ Restart Python** restarts SciStack's Python process; you rarely need it, but it's there if something gets stuck.

## The building blocks

The palette has a tab for each kind of node:

| Node | What it is | Example |
|---|---|---|
| **Function** (`f(x)`) | One processing step. Either a function you wrote, or one from a library. | `filter_signal`, `pandas.read_csv`, `numpy.mean` |
| **Variable** (`x`) | A named kind of data, saved in the database at each of your schema locations. | `RawForce`, `PeakForce` |
| **Parameter** (`P`) | A setting passed to a function. Give it several values and the function runs once for each. | `cutoff_hz = 10, 15, 20` |
| **Path Input** (📁) | A pattern for finding files on disk, one file per schema location. | `data/{subject}/{session}.csv` |
| **Submodule** (⧉) | A group of steps packed into a single node, to keep a big pipeline readable. | `preprocessing` |

There's also **glue**: a small piece of free-form code placed between a variable and a function, for quick reshaping (renaming a column, picking a row) that doesn't deserve its own function.

## Building a pipeline

### 1. Add your functions

Functions you write in your project's `src` folder (`.py` or `.m` files) appear automatically in the **Functions** tab. Drag one onto the canvas to use it. Double-click a function node to open its source code in the editor.

To use a function you didn't write, click **+** in the Functions tab and type its name, such as `pandas.read_csv` or `numpy.mean`. You don't need to write a wrapper around it.

The **Process / Plots / Stats / Glue** filter at the top of the list helps in a large project. Functions whose names start with `plot_` or `stat_` are listed as plots and statistics. They're the **endpoints** of a pipeline: the figures and results the processing builds up to.

/// tip | Why your code stays in files
Keeping functions in normal files means you can use them with or without SciStack, test them, put them under version control and share them. The canvas only records how they're wired together.
///

### 2. Add variables

Click **+** in the **Variables** tab and give the new variable a name, such as `PeakForce`. Then drag it onto the canvas. You don't need to describe what it holds. SciStack works that out from the first value saved to it.

### 3. Point at your files with a path input

Raw data usually starts in files. A path input is a template that tells SciStack where each file lives, using your schema keys in curly braces:

```text
data/{subject}/{session}/force.csv
```

SciStack fills in the braces for every file it finds, so `data/S01/pre/force.csv` is read as the file for `subject = S01, session = pre`. If your whole dataset is in one file, the template is just its path, such as `data/ratings.csv`.

Click **+** in the **Path Inputs** tab, name it, and set the template in its settings. If the same data is stored under two different folder layouts, add an **alternate template**.

### 4. Add parameters (optional)

A parameter is a setting that you want SciStack to keep track of, such as a filter cutoff. Click **+** in the **Parameters** tab, then add one or more values. If you give it three values, the function it feeds runs three times, and the three results are kept side by side as **variants**. You don't need a separate copy of the pipeline for each setting.

### 5. Connect them

Drag from the small handle on one node to the handle on another:

- **path input → function input**: the function receives the file path.
- **function output → variable**: the function's result is saved as that variable.
- **variable → function input**: the function receives that variable's data.
- **parameter → function input**: the function receives that setting.

A function only receives what you connect to it. SciStack never guesses based on names. If an input isn't connected, the node turns red and tells you before you run it.

/// info | 📷 Screenshot
**Show:** dragging an edge from a variable's handle to a function's input handle, with the input names visible on the function node.
///

#### Inputs that have a default

A function node shows a handle for each input it needs, and for each input something is connected to. Inputs that already have a default value, like `pandas.read_csv`'s `sep=','` and its other 40-odd settings, stay out of the way until you want one. To connect one of them:

- Drag a connection onto **＋ argument** under the function's name, and choose the input from the list, or
- Click **＋ argument**, choose the input, then drag onto its new handle.

Type in the box to filter the list. Each input is listed with its default, so you can see what the function uses when you leave it alone. **Ctrl+Z** hides an input you showed by mistake.

/// info | 📷 Screenshot
**Show:** a `pandas.read_csv` node with only `filepath_or_buffer` showing, and its **＋ argument** list open with `se` typed, `sep = ','` at the top.
///

## Running

There are two ways to run:

| Control | Where | What it runs |
|---|---|---|
| **▶ Run** | On a function node | That one step, for every schema location it covers. |
| **▶ Run until here** | Right-click a function node | That step and every step before it that isn't up to date. A preview lists the steps first, so you can check before anything runs. |

Endpoint nodes also have a **👁 Show** button. It draws the figure or result as a draft, without saving anything, so you can adjust it as often as you like.

While a run is going, the Runs dock shows its progress. When it ends, the dock summarises what finished, what failed and why, and what was skipped. Each run also gets an entry in `scistack.log`, next to your database, which says what failed and whether it is something you can fix or a SciStack bug. Full technical detail is in `scistack-debug.log`.

**Running again is safe.** If a function produces the same result at the same location, SciStack keeps the existing record rather than adding a duplicate. You can re-run after any change without cleaning up first.

### What the colours mean

| Colour | Meaning |
|---|---|
| **Green** | Up to date: this step has results for every location it should cover, from the current code and settings. |
| **Red** | Something needs attention: results are missing or out of date, an input isn't connected, or a step before it is red. |
| **Yellow** | Pending: a parameter value you've added but haven't run yet. |

Red flows downstream. If you edit a function, it turns red, and so does everything that depends on it, because those results were built from the old version. Run it again and the whole chain turns green.

/// warning | Changing an input file doesn't turn anything red
SciStack records *which* file was read, not what was inside it. If you edit or replace a data file but keep its name, nothing turns red. Re-run the loader yourself.
///

## Node settings

Click a node to see its settings in the sidebar.

### Functions

| Section | What it controls |
|---|---|
| **Variants** | Every combination of parameter values this function runs with. Click **hide** to stop running one combination without deleting its results. |
| **Inputs** | For an input that's a table, which of its columns the function receives. **Run once per column** calls the function for each column; **Group columns** then passes columns that belong together (a score and its date) as one group. |
| **Outputs** | Python functions only: the values the function returns, in order. Rename a port, add more with **+ output**, reorder with ↑ ↓, and connect each port to the variable it saves to. (MATLAB functions take their outputs from the function's signature.) |
| **Filters** | Conditions a record must meet to be used, such as `Rating > 0`. |
| **Schema keys** | Which schema locations the function runs at, chosen in the same picker as Plot Studio's and Stat Studio's **Schema keys**. Everything runs unless you leave some out. |
| **Schema Level** | Which schema keys the function runs **once per**. See below. |
| **Run Options** | Less common options: a dry run that only previews, or passing data to the function as a table that keeps its schema columns. |

**Schema level** is the setting that matters most. Suppose your schema is `participant, brand`:

- Tick **participant and brand**: the function runs once per rating and sees one number at a time.
- Tick **brand** only: it runs once per brand and receives every participant's rating for that brand. This is how you compute a per-brand summary.
- Tick **nothing**: it runs once, on the whole dataset. This is how you run a test that compares the brands.

You rarely need to set it by hand. SciStack picks a sensible level from the step's inputs, and you change it only when you want something different.

A ticked key is what Plot Studio and Stat Studio call **Separate**: one run per level, like one figure or one table per level. An unticked key isn't averaged: its rows all reach the function together, and the function decides what to do with them.

#### Columns that belong together

Some columns only mean something together, like a walking-test score and the date it was taken. In **Inputs**, open the input's column button, tick **Run once per column**, then **Group columns**. Each row is one group: add columns with **+ column**, reorder with ↑ ↓, and add rows with **+ Add group**. The function receives each group as a table of its columns.

- If the function has **several outputs**, each row shows the output it saves to (**→ SixMWT**). Rows pair with outputs in order, so ↑ ↓ change which output a group goes to.
- If it has **one output**, each row has a name box instead: the name of that group's column in the output.

The line under the rows says what will happen, or in red why it can't run yet; nothing is saved until it can. A participant with no data in a group (every value blank) gets no record for that group's output, so missing tests stay missing.

/// info | 📷 Screenshot
**Show:** the Inputs section with **Group columns** ticked, two group rows (6MWT and 10MWT with their date columns) each ending in → their output, and the "Split: each group saves to its own output" line.
///

### Variables

Clicking a variable shows a **quick plot** of its data, a table of its **variants** with how many records each one holds, and two buttons: **Open Plot Studio →** for building a proper figure (see [Visualize](visualize.md)) and **Open Stat Studio →** for its statistics (see [Summarize](summarize.md)).

Right-click a variable for more:

- **📈 Plot** opens it in Plot Studio.
- **📊 Statistics** opens it in Stat Studio.
- **▦ Data view** shows every location and whether this variable (and every step before it) has data there, and why not. See [Did It Work?](../getting-started/checking-your-pipeline.md).
- **◎ Show origin** goes to the step that makes this variable, even on another pipeline or inside a submodule.
- **🧬 Variants…** lists each version of this variable as a card: which settings and code produced it, and how many locations it covers. **Make current** picks which version plots and later steps use by default. **Delete** removes a version you're sure you don't need.

/// info | 📷 Screenshot
**Show:** the Variants popup for a variable with two variants (two parameter values), one marked current.
///

## Finding missing data

Real datasets have gaps: a participant who skipped a session, a file that never got copied. Click **▦ Data** in the header to see every location against every variable in pipeline order, why each gap is there, and where subjects drop out. Each function node's chip (**✕ 3 failed**, **↓ 2 missing input**) opens the same view on just those locations. [Did It Work?](../getting-started/checking-your-pipeline.md) explains every state, the run report, and **🧪 Try on…**.

## Undo, copy and paste

Everything you do on the canvas can be undone with **Ctrl+Z** (**Cmd+Z** on a Mac) or the undo buttons, including adding, moving, connecting and removing nodes. Select nodes and press **Ctrl+C** / **Ctrl+V** to copy part of a pipeline.

Removing a node or edge from the canvas never deletes data. A step you remove is hidden, its results stay in the database, and you can bring it back.

## Larger projects

- **Submodules** pack a group of steps into one node. Double-click it to go inside. The breadcrumb above the canvas shows where you are. To make one from steps already on the canvas, select them and click **⧉ Extract N nodes to submodule**, then name it. Changed your mind? **Ctrl+Z** puts the steps back exactly as they were. Extracting and undoing only rearrange the canvas: no results are lost and nothing needs to run again.
- **Ports** are how a submodule connects to the rest of the canvas. Extracting creates them for you: one for each connection that crosses the edge of your selection. Inside the submodule they appear as small **in** and **out** nodes. Building one by hand? Open it and click **⇥ Add input port** or **Add output port ⇥**. Double-click a port's name to rename it. Ports run in the same top-to-bottom order as these nodes, so drag one up or down to reorder. A selection where a path leaves and comes back in can't be extracted: include the nodes in between. A submodule has one set of connections, wherever it is placed. To connect one placement differently, click **⎘ Duplicate** on it first: it gets its own copy, keeps its connections, and later edits to one no longer reach the other.
- **Pipelines** keep separate questions on separate canvases while they share the same data and functions. The **Pipelines** tab of the left panel lists them all. Click one to open it; search looks at names and descriptions. **⋯** on a pipeline copies, renames, exports, opens or closes it. Close the ones that need no attention: they move to **Closed**, keep their data and results, and stay in project exports. With none open, a start screen shows the same list.
- **◂ ▸** left of the tabs go back and forward between the canvases you visited, like a browser's buttons (also **Alt+Left** and **Alt+Right**).

## Sharing and reporting

- **📄 Report** collects every saved figure and statistical result into one web page, each labelled with where it came from.
- **⋯ → Export project…** in the header packs the project into a single bundle file. A colleague opens it with **SciStack: Import Project Bundle…** from the Command Palette.
- **⋯ → Export to share** on a pipeline in the **Pipelines** list, or **⇧** on a submodule node, saves just that piece. **Import** in the **Pipelines** list adds a pipeline to your project.
- **⇪ Share as library** packages a submodule so other projects can install it and get your updates. The library lives in your project's `libs/` folder and stays editable; **⇪** on its row under **Libraries** publishes your later changes into it.
- **Libraries** in the sidebar lists the libraries the project uses: yours (✏) and installed ones (🔒, read-only). **✎ Make my own copy** turns an installed library into one of yours under a new name. Steps renamed by any of these keep their results when their code didn't change.
- **⚙** on a placed library pipeline shows its **tunables**: the Parameters and path inputs it needs (your project's values win) and step values you can set for that placement only.
- **⋯ → Verify reproduction…** in the header compares your re-run of an imported project with the results the original author got. It runs nothing itself.

[What Can I Share?](../sharing/overview.md) explains which to use, and which copies stay linked to where they came from.

## Next steps

- [Visualize](visualize.md): turn any variable into a figure with Plot Studio.
- [Summarize](summarize.md): tables of statistics and test results with Stat Studio.
- [Best Popcorn](../examples/best-popcorn.md): a complete analysis, built entirely in the GUI.
