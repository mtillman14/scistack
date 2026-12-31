# Share a Pipeline or Submodule

<!-- Ground truth: scistack-gui Pipelines/PipelinesList.tsx + pipelineActions.ts
     (Copy, Export to share, Export as code, Import + its message), DAG/PipelineNode.tsx
     (⎘ Duplicate, </>; its ⇧ is the library export, ExportLibraryButton.tsx), services/portability_service.py (closure export,
     reuse identical / fork "(imported)" by pipeline_id, globals reused by
     name, missing PathInput/Sweep materialised, hides not applied, no
     code/data/history), scope_service.duplicate_pipeline,
     code_export_service.py. -->

You don't have to share a whole project to share a piece of it. A **pipeline** (one tab) can be saved as a small `.json` file and imported into someone else's project, with every submodule it uses inside it. A **submodule** (one ⧉ node) is shared as a [library file](libraries.md), which carries its code too.

/// warning | The file holds the wiring, not the code
A pipeline file holds the canvas: which steps, how they're connected, and their settings. It does **not** hold your functions' code, run history or results. The person importing needs the same functions in their project already: a labmate working in a copy of the same project, or someone who installed the same [library](libraries.md). If they don't have the code, [export the whole project](export-import.md) instead.
///

## Export a pipeline

In the left panel's **Pipelines** tab, click **⋯** on the pipeline and choose **Export to share**. The file is saved with the pipeline's name, and a message says where.

The file carries the pipeline's description too.

/// info | 📷 Screenshot
**Show:** a pipeline in the **Pipelines** list with its **⋯** menu open and **Export to share** highlighted.
///

## Export a submodule

Click **⇧** in the row of buttons on the submodule node (next to **▶ Run** and **⎘ Duplicate**). It saves the submodule, with its code, as a `.scimodule` library file, and your project stays as it is. The person you send it to imports it as a library they can edit. See [Export a submodule as a library file](libraries.md#export-a-submodule-as-a-library-file).

/// info | 📷 Screenshot
**Show:** a submodule node with its **▶ Run**, **⎘ Duplicate**, **⇧** and **`</>`** buttons, **⇧** highlighted.
///

## Import

Click **Import** in the **Pipelines** list and pick the `.json` file. SciStack adds it to your project and opens it. Untick **Open after import** to put it under **Closed** instead, for a pipeline you only want to have; the choice is remembered on your computer.

/// info | 📷 Screenshot
**Show:** the message shown after an import that reused one submodule and found one function name missing.
///

What happens to each part:

| In the file | In your project |
| --- | --- |
| The pipeline | Added. If you already have one with the same name, the new one is named "… (imported)". |
| A submodule you **already have, unchanged** (you imported it before, or it came from the same project) | Your existing one is used; no second copy. |
| A submodule you already have but **have since changed** | Imported as a separate "… (imported)" copy. Yours is left alone. |
| A Parameter, path input or sweep with a name you already use | Yours is used, with your values. |
| A path input or sweep you don't have | Added to your project. Check its folder: it's the sender's. |
| A function or variable name your project doesn't have | Listed in the message after the import. The node is on the canvas but can't run until the code is in your project. |
| Connections the sender had hidden | Not applied. They belonged to the sender's run history. |

Nothing is run, and nothing in your database changes, until you run it.

/// tip | A file is a snapshot
An imported pipeline isn't linked to the sender's. When they send an updated file, importing it gives you a second copy ("… (imported)") next to the one you have, so you can compare the two; close the one you don't want. To share a submodule that will keep changing, send it as a [library file](libraries.md) instead.
///

## Duplicate inside your own project

To try a variation without touching the original, duplicate it:

- **⋯ → Copy** on a pipeline in the **Pipelines** list makes a new one with the same steps. Use it for a sibling question (gait symmetry → gait speed).
- **⎘ Duplicate** on a submodule node makes a new, independent submodule with the same steps.

A duplicate copies the steps that belong to that pipeline or submodule. **Submodules placed inside it are not copied**: both the original and the duplicate use the same ones, so editing inside such a submodule changes both. To change it in one place only, duplicate that submodule too and use the duplicate there. See [Linked or independent?](overview.md#linked-or-independent).

Duplicates don't recompute anything that has already run: a step with the same inputs, code and settings shows as up to date in both.

/// info | 📷 Screenshot
**Show:** a pipeline copied into a second tab, both tabs visible, the duplicate's canvas showing the same submodule node as the original.
///

## A plain script instead

**⋯ → Export as code** on a pipeline, or **`</>`** on a submodule node, translates it into a standalone Python or MATLAB script (whichever language its functions are written in) that someone can read or run without SciStack. The script calls your functions, so they need your code too.

## Next steps

- [Libraries](libraries.md): when several projects should reuse a submodule and get your updates.
- [Export & Import Projects](export-import.md): share everything at once, code included.
