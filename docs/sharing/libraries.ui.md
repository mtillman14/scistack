# Libraries

<!-- Ground truth: scistack-gui Sidebar/ExportLibraryButton.tsx (⇧ Export:
     share / publish, then the .scimodule; services/library_authoring.export_library),
     Sidebar/LibrariesSection.tsx Import (services/library_service.import_library_file,
     scidb/project/library.py pack / unpack / changed_since_import),
     scifor.project.discovery authored_library_dirs + is_library_folder (library
     folders found in libs/ and inside modules folders), services/library_authoring.py (share, publish,
     copy: check_new_name -> plan_library -> write_library -> switch_project;
     refusals, collisions), scidb/project/library.py write_library (layout:
     pyproject.toml, src/<lib>/, generated __init__.py re-exports,
     pipelines/*.json, entities file with [library] derived_from,
     matlab/+<lib>/), scifor.project.discovery authored_library_dirs (libs/<name>/),
     scidb/store/rename.py rename_functions (results carried across a rename),
     library_cli.py (`scistack library create|copy|build`),
     Sidebar/LibrariesSection.tsx (+ / ✎ copy under a new name / × / 🔒 and ✏
     rows), services/library_service.py (seed, re-sync only for installed
     libraries, placing declares what is missing, tunables),
     Tunables/TunablesPanel.tsx + ProjectTunables.tsx, library_lock.py
     (installed libraries read-only), scidb/project/bundle.py wheelhouse, design
     .claude/plan-library-fork-chain.md and docs/claude/portability.md
     "Reusing code". -->

A **library** is a submodule packaged as an ordinary Python package, so that any number of projects can install it and use it. Use one when a group of steps (your lab's EMG preprocessing, say) belongs in several projects and you'll keep improving it: everyone who uses it gets your new version by installing it, the same way they'd update `numpy`.

Compared with sending a [submodule file](pipelines.md):

| | Submodule file (`.json`) | Library file (`.scimodule`) |
| --- | --- | --- |
| Carries the code | no | yes (Python and MATLAB) |
| Recipient can edit it | yes, it's their copy | yes, it's an ordinary folder once imported |
| Several of their projects can use one copy | no | yes: every project whose code folders include it |

There are two kinds of library in a project, and the **Libraries** list shows which is which:

- **A library folder** (✏): one you made here with **⇧ Export** or **✎ Make my own copy** (in your project's `libs/` folder), one you **Import**ed, or any library folder inside one of the project's [code folders](../getting-started/project-files.md). You edit its pipelines on the canvas, and **⇧** exports your changes.
- **Installed** (🔒): someone else's, installed with `pip`. Read-only; make your own copy to change it.

A library looks the same on every computer, however many times it was copied: `pyproject.toml`, and `src/<name>/` with its code, its pipelines and its declarations.

A library can also carry **plot types** and **figure hooks**: any `plot_` function that takes an `ax`, or any function whose first parameter is `fig`, in its `src/<name>/` folder. Exported with the library, they appear in the **Chart** group (under the library's name) and in **Appearance → Figure hooks** of every project that uses it, named `<library>.<function>`. **✚ New plot type…** and **✚ New hook…** in Plot Studio can write straight into one of your library folders. See [Visualize](../gui/visualize.md#your-own-plot-types).

## Export a submodule as a library file

1. In the sidebar's **Edit** tab, find the submodule under **Submodules** and click **⇧** on its row.
2. Enter the **library name**: the name its functions are called by (`emg_tools` → `emg_tools.bandpass`). Letters, digits and underscores, starting with a letter.
3. Click **Export…** and choose where to save the file (`emg_tools.scimodule`).

Exporting can't be undone with **Ctrl+Z**: it writes files and renames steps, not just the canvas.

Two things happen. First the library is written to `<your project>/libs/emg_tools/`, and your project switches to it straight away: the submodule is now the library's pipeline (the same one, wherever you placed it), its steps are called `emg_tools.…`, and it stays editable here. Then that folder is saved, byte for byte, as the one `.scimodule` file. Send the file to whoever should have the library.

**Your results stay current.** Renaming a step would normally mean running it again under its new name. When the step's code didn't change, SciStack copies its results over to the new name instead, without running anything: the canvas stays green. The report lists, for every renamed step, how many results were carried, or why not (its code changed, or it never ran), in which case it needs a run. The old name's results are kept as history, and the old step is hidden from the canvas, not deleted.

/// info | 📷 Screenshot
**Show:** the Submodules list in the Edit tab with the **⇧** button on one row highlighted, and the **Export as a library** popover open with the name filled in and the `libs/` folder shown.
///

/// info | 📷 Screenshot
**Show:** the Export report: `Saved emg_tools 0.1.0 to …/emg_tools.scimodule`, then `filter_emg → emg_tools.filter_emg — results carried`, and the dependencies.
///

### What goes in

- The submodule's steps and wiring, including any submodules inside it.
- The code those steps run: each Python function's file, plus the project files it imports; each MATLAB `.m` file, plus the project helpers it calls.
- The Variables it uses.
- Its Parameters and path inputs, as **defaults**. A project that uses the library keeps its own values (see [Tunable values](#tunable-values)).
- The packages its code imports, as the library's dependencies.

What a library never holds: which subjects or sessions you ran it on, your run history, your data, or who made it. It does record which libraries it was copied from (`derived_from` in its `scistack_entities.toml`).

The report also lists the **step values** you left unwired, like a function's `gain=1.0` default that no Parameter feeds. People who use the library can still set them per placement, but if a value is meant to be tuned, consider making it a Parameter before sharing.

Some submodules can't be exported yet, and the message says why: one whose function code isn't found, one with another library's pipeline placed inside it, or one with a [glue](../gui/process.md) step in it.

### The library folder

```
libs/emg_tools/
├── pyproject.toml              name, version (starts at 0.1.0), dependencies
└── src/emg_tools/
    ├── __init__.py             `from emg_tools import bandpass` works
    ├── filters.py              your Python code, imports rewritten to emg_tools
    ├── scistack_entities.toml  its Variables, Parameter / path input defaults, derived_from
    ├── pipelines/
    │   └── preprocessing.json  the submodule itself
    └── matlab/+emg_tools/      your MATLAB code, if any
```

A `.scimodule` holds exactly this folder (build leftovers such as `dist/` and `__pycache__/` are left out). It's also a standard Python package. Before exporting, open `pyproject.toml` and check the dependency list, and add a `description` if you like.

## Import a library file

1. Under **Libraries** in the sidebar's **Edit** tab, click **â© Import**.
2. Pick the `.scimodule` file.
3. Pick the folder to unzip it into. The picker starts at your project folder every time; pick the folder where you keep your science code if other projects should use the library too. The library lands in `<that folder>/emg_tools/`.
4. Confirm. If that folder isn't one of the project's code folders yet, it is added, so the project finds the library there.

The library then appears under **Libraries** with ✏: an ordinary library folder you can edit, run and export again. Unzipping runs none of its code, but the project then loads it, which does, so only import library files you trust.

**One copy, several projects.** Any project whose code folders include that folder finds the library there, with nothing more to do. They all use that one copy, so an edit made through one project is the code the others run next time (their affected steps show as out of date).

**Where it came from** is kept in the folder (`.scimodule-origin.json`: the file, its version, each file as it was imported). The library's row says when files have changed since the import.

**Importing never replaces a folder.** If `<folder>/emg_tools/` already exists, Import stops and says whether that copy was changed since it was imported. Move or rename it first.

**Moving a library is cut and paste.** A library folder can be moved, for example from `libs/` into your code folder, by moving the folder. The project finds it by its folder and refers to it by name only, so placements and results stay as they were; click **Refresh** afterwards. The same library name in two folders the project can see is an error naming both, and neither is used until one is moved.

## Change your library and export it again

A library folder's pipelines are edited like any submodule: open one from **Libraries** (✏), add or rewire steps, run them. The canvas is your working copy; the library's files change only when you export.

To export again, click **⇧** on the pipeline's row under **Libraries**. It first writes the canvas into the library's folder, together with any of your project's code it now uses, renamed into the library (`rectify` → `emg_tools.rectify`, with its results carried over), then saves the folder as a new `.scimodule`. Code already in the library is never overwritten: edit it in the library's `src/emg_tools/` folder directly.

If two things would land on the same name, the export stops and names both, and nothing is written: for example your project's own `filter_emg` and the library's `emg_tools.filter_emg`, or your project's `steps.py` and the library's `steps.py`. Rename one and export again.

### Releasing a new version

Raise `version` in the library's `pyproject.toml` before exporting: the file, the Import confirmation and `.scimodule-origin.json` all show it.

## Other ways to distribute it

A library folder is also a standard Python package, for people who don't use SciStack's Import:

| To share with… | Do this | They install with |
| --- | --- | --- |
| Your lab, through Git | put the library folder in its own Git repository (GitHub, GitLab…) | clone it into one of their code folders, or `python -m pip install "git+https://github.com/your-lab/emg_tools"` |
| Anyone with pip | build a wheel: `scistack library build "<library folder>"` (the `.whl` appears in its `dist/`) | `python -m pip install emg_tools-0.1.0-py3-none-any.whl` |
| Everyone | publish it to PyPI, like any Python package ([packaging.python.org](https://packaging.python.org/en/latest/tutorials/packaging-projects/)) | `python -m pip install emg_tools` |
| Someone you're sending a whole project | tick **Wheelhouse** when you [export the project](export-import.md) | nothing extra |

A library installed with pip is read-only (🔒) in their projects; see below.

From a terminal: `scistack library export --from-submodule <name> --name emg_tools --out emg_tools.scimodule`, `scistack library import emg_tools.scimodule --into <folder> --add-to-modules`, and `scistack library copy emg_tools --as my_emg`.

## Use an installed library in a project

A library installed with `pip` (not imported from a `.scimodule`):

1. Install it into the project's `.venv` (above).
2. In the sidebar's **Edit** tab, under **Libraries**, click **+**, type the library's name and press **Enter**.
3. Its pipelines appear under it with a 🔒. Drag one onto the canvas to place it, and connect its inputs like any submodule. Click it in the list to look inside.

Placing it declares what your project is missing by itself: the Parameters it needs, with the library's defaults, and its path inputs, with the library's file templates and no folder yet (set where your files are before running).

If a pipeline shows faded ("Not loaded yet"), click **Refresh**.

/// info | 📷 Screenshot
**Show:** the **Libraries** section with one library (📦 emg_tools) and its 🔒 ⧉ preprocessing pipeline, and the same pipeline placed on the canvas and connected.
///

Its functions are named after the library (`emg_tools.bandpass`), so they never clash with your own `bandpass`. Its Variables are not: a library's `RawEMG` and your project's `RawEMG` are the same Variable when they're declared the same way. If they're declared differently, SciStack says so and names both places.

MATLAB code in a library is added to MATLAB's path for you; call it as `emg_tools.bandpass`.

### Tunable values

Click **⚙** on a placed library pipeline to see what you can tune:

- **Parameters** (like `CUTOFF`) are project-wide. **Your project's value always wins**: if your project already declares `CUTOFF`, the library uses your value, and its default is only shown beside it. Edit them in the sidebar.
- **Path inputs** say which file template they read and whether they still **need a root folder**. A library never carries one; set yours in the sidebar. A run before it's set says which path input needs one.
- **Step values** are a step's own settings that no Parameter feeds (`emg_tools.filter_emg.gain`). They belong to this placement: two placements of the same library keep their own. Type a new value to change it; the next run uses it. **P** (*Make this a Parameter*) creates a project Parameter holding the current value and points this placement at it.

Under **Libraries**, **Tunables of placed libraries** lists every placement in the project, nested ones included, with the same rows.

/// info | 📷 Screenshot
**Show:** a placed library pipeline with its **⚙** panel open: `CUTOFF 20 library default`, a path input marked *needs a root folder*, and a step value with its **P** button.
///

### Read-only, and why

An installed library's pipeline is **read-only** in your project. Anything you change inside it would be overwritten by the next version, so SciStack refuses the edit and says how to make it editable (make your own copy).

What you can still change, because it belongs to your project:

- where the pipeline is placed and what feeds it (its connections and input bindings),
- its tunable values (above),
- how its nodes are positioned,
- which subjects or sessions are excluded.

## When the library changes

Every time the project opens or you click **Refresh**, SciStack checks each installed library's pipelines against the installed version:

- **Unchanged:** nothing happens.
- **Changed** (you installed a newer version): the library's pipelines are replaced with the new ones. Your placements, connections and tunable values stay.
- **A pipeline the new version no longer has:** it stays on your canvas as it was, and SciStack reports it. Nothing is deleted.

Library folders (✏) are never replaced from their files: your canvas is the working copy.

A new version whose **code** changed marks the steps that use it as out of date, as with any code change: run them to bring the results up to date.

To get a newer version, install it again (`python -m pip install --upgrade emg_tools`, or the new wheel), then **Refresh**. With an `-e` install, edits to the library's code take effect at the next **Refresh**, without reinstalling.

## Make my own copy, or stop following

Two ways to stop an installed library's updates from reaching your project, under **Libraries**:

| Button | What happens | Use it when |
| --- | --- | --- |
| **✎ Make my own copy** | Asks for a **new name**. The library is copied to `libs/<new name>/` as a library of yours, every place you used the original switches to the copy, its steps are renamed `<new name>.…` (results carried over where the code is unchanged), and its pipelines become editable. The original leaves your list (it stays installed). | You want to change it for this project, or share your own version of it. |
| **×** Stop using | The library leaves your list. Its pipelines stay on your canvases as they were, and no longer update. | You no longer need it. |

Both are **unlinking**: from then on, new versions of the original don't reach this project. Make my own copy is all or nothing: every pipeline of that library switches to your copy.

Your copy is a library like any other: share it onwards and the next person installs only yours. It records where it came from (`derived_from = ["emg_tools"]`), never who made it, and doesn't depend on the original.

### Copies of copies

A copy can itself be copied, as many times as you like. Each copy adds its parent to the front of the list, so the newest is first:

| Library | Made by | `derived_from` | Depends on |
| --- | --- | --- | --- |
| `emg_tools` | your lab, ⇧ Export | (none) | its own packages |
| `my_emg` | a colleague, ✎ Make my own copy of `emg_tools` | `["emg_tools"]` | its own packages, not `emg_tools` |
| `site_emg` | a student, ✎ Make my own copy of `my_emg` | `["my_emg", "emg_tools"]` | its own packages, not `my_emg` or `emg_tools` |

Every copy has everything it needs inside it: whoever installs `site_emg` needs neither `my_emg` nor `emg_tools`. Each copy is renamed all the way through (`site_emg.filter_emg`), and the results already in that project are carried over to the new names as usual. The new name can't be a folder already in `libs/`, or the name of any module the project can already import, the library you're copying included.

/// info | 📷 Screenshot
**Show:** the **Make my own copy** prompt for a library with the new name filled in, and afterwards the copy in **Libraries** marked *yours* with ✏ rows.
///

## Next steps

- [What Can I Share?](overview.md): which way of sharing fits, and what stays linked.
- [Export & Import Projects](export-import.md): the **Wheelhouse** option sends libraries along with a project.
