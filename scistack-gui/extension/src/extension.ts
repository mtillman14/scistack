/**
 * SciStack GUI — VS Code Extension entry point.
 *
 * activate() is called when the user first triggers a SciStack command.
 * deactivate() is called when the extension is unloaded.
 *
 * This file is the command layer and nothing else. Everything that used to
 * live here at module scope — the Python process, the canvas, the `.duckdb`
 * watcher, the status bar item, `lastStartArgs` — belongs to a `Session`
 * (see `session.ts`), because there can now be one per open database. While
 * those were singletons, "Open Pipeline" on a second database killed the
 * first one's server and reused its canvas: the graph changed but the
 * header did not, since nothing re-fetches `get_info` (reported 2026-09-22).
 */

import * as path from 'path';
import * as vscode from 'vscode';
import { importProjectBundle } from './bundleImport';
import { PlotPanel, PlotTarget } from './plotPanel';
import { declarationOf, describeSchema, parseSchemaText } from './schemaKeysText';
import type { SchemaDeclaration } from './schemaKeysText';
import { Session, SessionManager } from './session';
import { SIDE_VIEW_ID, SidePanelProvider } from './sidePanel';

let sessions: SessionManager;
let outputChannel: vscode.OutputChannel;
let statusItem: vscode.StatusBarItem | null = null;

export function activate(context: vscode.ExtensionContext) {
  outputChannel = vscode.window.createOutputChannel('SciStack');
  sessions = new SessionManager(context, outputChannel);
  sessions.onDidChange(updateStatusBar);
  // Which copy of the extension is running. VS Code's own UI never shows the
  // path, and a development copy silently wins over the installed release
  // (2026-10-16: a hand-built 0.1.0 under the Marketplace 0.1.37).
  const me = sessions.extensionIdentity();
  outputChannel.appendLine(`SciStack extension ${me.version} (${me.mode}) loaded from ${me.path}`);

  const openPipeline = vscode.commands.registerCommand(
    'scistack.openPipeline',
    async () => {
      // Open existing DB or create a new one?
      const dbChoice = await vscode.window.showQuickPick(
        ['Open existing database', 'Create new database'],
        { placeHolder: 'SciStack: Open or create a .duckdb file?' }
      );
      if (!dbChoice) return;

      let dbPath: string;
      let schemaKeys: SchemaDeclaration | undefined;
      if (dbChoice === 'Open existing database') {
        const dbUris = await vscode.window.showOpenDialog({
          canSelectFiles: true,
          canSelectFolders: false,
          canSelectMany: false,
          filters: { 'DuckDB Database': ['duckdb'] },
          title: 'Select SciStack Database',
          defaultUri: vscode.workspace.workspaceFolders?.[0]?.uri,
        });
        if (!dbUris || dbUris.length === 0) return;
        dbPath = dbUris[0].fsPath;
      } else {
        const folderUris = await vscode.window.showOpenDialog({
          canSelectFiles: false,
          canSelectFolders: true,
          canSelectMany: false,
          title: 'Select folder for new SciStack database',
          openLabel: 'Select Folder',
          defaultUri: vscode.workspace.workspaceFolders?.[0]?.uri,
        });
        if (!folderUris || folderUris.length === 0) return;
        const folderPath = folderUris[0].fsPath;

        const nameInput = await vscode.window.showInputBox({
          prompt: 'Database filename',
          placeHolder: 'e.g. my_pipeline.duckdb',
          validateInput: (v) => {
            const trimmed = v.trim();
            if (!trimmed) return 'Provide a filename';
            if (trimmed.includes('/') || trimmed.includes('\\')) {
              return 'Filename must not contain path separators';
            }
            return null;
          },
        });
        if (!nameInput) return;
        const fileName = nameInput.trim().endsWith('.duckdb')
          ? nameInput.trim()
          : `${nameInput.trim()}.duckdb`;
        dbPath = path.join(folderPath, fileName);

        const keysInput = await vscode.window.showInputBox({
          prompt: 'Schema keys (comma-separated, top-down; a semicolon starts another branch)',
          placeHolder: 'e.g. subject, session   or   brand, category, item; brand, location, person',
          // The rules are scifor's SchemaTree.from_paths; the live line shows
          // the mistake (a key with two parents) or the branches it read.
          validateInput: (v) => {
            const parsed = parseSchemaText(v);
            if (parsed.error) return parsed.error;
            return { message: describeSchema(parsed.branches), severity: vscode.InputBoxValidationSeverity.Info };
          },
        });
        if (!keysInput) return;
        schemaKeys = declarationOf(parseSchemaText(keysInput).branches);
      }

      // No "how should SciStack discover your code?" step: pipeline code is
      // discovered from the workspace folder containing this database once
      // it is open (see SessionManager.open and serverArgs.ts).
      await sessions.open(dbPath, schemaKeys);
      updateStatusBar();
    }
  );

  const restartPython = vscode.commands.registerCommand(
    'scistack.restartPython',
    async () => {
      // The ACTIVE session, not a remembered set of start args: with two
      // databases open, "restart" can only sensibly mean the one you are
      // looking at.
      const session = sessions.resolveForCommand('restartPython');
      if (!session) {
        vscode.window.showWarningMessage(
          'SciStack: No pipeline has been opened yet — run "SciStack: Open Pipeline" first.'
        );
        return;
      }
      outputChannel.appendLine(`Restarting the Python process for ${session.label}...`);
      const ok = await sessions.restart(session);
      if (ok) {
        vscode.window.showInformationMessage(
          `SciStack: Python process restarted for ${session.label}.`,
        );
      }
    }
  );

  /**
   * List the open databases, and switch to one.
   *
   * With several sessions open, "which one am I about to act on?" needs an
   * answer that is visible rather than inferred — this command is it, and
   * the status bar item runs it.
   */
  const switchSession = vscode.commands.registerCommand(
    'scistack.switchSession',
    async () => {
      const open = sessions.all();
      if (open.length === 0) {
        vscode.window.showInformationMessage(
          'SciStack: no database is open — run "SciStack: Open Pipeline".',
        );
        return;
      }
      const active = sessions.active;
      const picked = await vscode.window.showQuickPick(
        open.map((s) => ({
          label: s === active ? `$(check) ${s.label}` : s.label,
          description: s.dbPath,
          detail: `project: ${s.projectRoot ?? '(none)'}`,
          session: s,
        })),
        { placeHolder: 'Switch to which SciStack database?' },
      );
      if (!picked) return;
      picked.session.dagPanel?.reveal();
      sessions.setActive(picked.session.id);
    }
  );

  /**
   * Report what is open, for when a tab misbehaves.
   *
   * The question a multi-session bug always starts with is "which server is
   * that tab actually talking to?", and nothing in VS Code shows it.
   */
  const showSessions = vscode.commands.registerCommand(
    'scistack.showSessions',
    () => {
      outputChannel.appendLine('');
      outputChannel.appendLine(
        `=== SciStack sessions (${sessions.size} database, ` +
        `${sessions.everything().length - sessions.size} plot-only) ===`,
      );
      const active = sessions.active;
      for (const s of sessions.everything()) {
        outputChannel.appendLine(
          `${s === active ? '*' : ' '} ${s.label}` +
          `  db=${s.dbPath || '(none — plot only)'}` +
          `  project=${s.projectRoot ?? '(none)'}` +
          `  debugPort=${s.debugPort ?? '(off)'}` +
          `  canvas=${s.dagPanel ? 'open' : 'none'}` +
          `  plotTabs=${s.plots.size}`,
        );
      }
      outputChannel.appendLine('=== end of session list ===');
      outputChannel.show(true);
    }
  );

  /**
   * Report what the run watcher believes about every MATLAB run in flight.
   *
   * "Why is this node still spinning?" has no other answer: the run is in
   * another process, behind a terminal nothing can query. This prints the
   * markers it is waiting for, whether each exists, MATLAB's PID, and the
   * last lock probe — which between them identify every failure mode the
   * watcher has.
   */
  const showMatlabRuns = vscode.commands.registerCommand(
    'scistack.showMatlabRuns',
    async () => {
      const session = sessions.resolveForCommand('showMatlabRuns');
      if (!session) {
        vscode.window.showInformationMessage(
          'SciStack: no database is open.',
        );
        return;
      }
      try {
        const result = (await session.python.request(
          'get_matlab_run_state',
          {},
        )) as { runs: Record<string, unknown>[] };
        outputChannel.appendLine('');
        outputChannel.appendLine(
          `=== MATLAB runs being watched by ${session.label} (${result.runs.length}) ===`,
        );
        if (result.runs.length === 0) {
          outputChannel.appendLine('  (none — no terminal-dispatched run is in flight)');
        }
        for (const run of result.runs) {
          outputChannel.appendLine(`  ${JSON.stringify(run)}`);
        }
        outputChannel.appendLine('=== end of MATLAB run state ===');
        outputChannel.show(true);
      } catch (err) {
        vscode.window.showErrorMessage(`SciStack: could not read MATLAB run state — ${err}`);
      }
    }
  );

  // --- Plot Studio -------------------------------------------------------
  // The studio is its own editor tab (see plotPanel.ts) so the pipeline canvas
  // stays visible beside it. Every entry point — the DAG's right-click, the
  // sidebar button, these commands — funnels through `scistack.openPlotPanel`,
  // so there is exactly one place that decides how a plot tab is opened.

  const openPlotPanel = vscode.commands.registerCommand(
    'scistack.openPlotPanel',
    async (target: PlotTarget = {}) => {
      const session = await sessionForPlot(target);
      if (!session) return;
      // One line per studio opened, naming its way in (studio-unification Stage 0).
      session.log.appendLine(
        `[Studio] open kind=${target.view ?? 'plot'} from=${target.from ?? 'unknown'} ` +
        `variable=${target.variable ?? target.plotFunction ?? target.statNode ?? (target.csvPath ? path.basename(target.csvPath) : '-')}`,
      );
      PlotPanel.show(context, session, target);
    }
  );

  const plotVariable = vscode.commands.registerCommand(
    'scistack.plotVariable',
    async () => {
      const variable = await vscode.window.showInputBox({
        prompt: 'Variable type to plot',
        placeHolder: 'e.g. StepLength',
      });
      if (!variable) return;
      await vscode.commands.executeCommand('scistack.openPlotPanel', {
        variable: variable.trim(),
        from: 'palette',
      });
    }
  );

  // The same way in for statistics (docs/claude/studio-unification.md):
  // StatStudio opens on a variable exactly as Plot Studio does.
  const summarizeVariable = vscode.commands.registerCommand(
    'scistack.summarizeVariable',
    async () => {
      const variable = await vscode.window.showInputBox({
        prompt: 'Variable type to summarize',
        placeHolder: 'e.g. StepLength',
      });
      if (!variable) return;
      await vscode.commands.executeCommand('scistack.openPlotPanel', {
        view: 'stat',
        variable: variable.trim(),
        from: 'palette',
      });
    }
  );

  // A .sciproject bundle becomes a NEW project, imported in its own process
  // (bundleImport.ts); opening it afterwards is the trust prompt.
  const importBundle = vscode.commands.registerCommand(
    'scistack.importProjectBundle',
    async () => {
      await importProjectBundle(outputChannel, async (dbPath) => {
        await sessions.open(dbPath);
        updateStatusBar();
      });
    }
  );

  // Right-click a .csv in the Explorer. This deliberately needs NO project and
  // NO database: it routes to scistackplot's CsvSource, which is the same
  // DataSource protocol the scidb path implements. With no pipeline open it
  // starts the database-less plot-only server rather than refusing.
  const plotCsv = vscode.commands.registerCommand(
    'scistack.plotCsv',
    async (uri?: vscode.Uri) => {
      const target =
        uri?.fsPath ??
        (
          await vscode.window.showOpenDialog({
            canSelectMany: false,
            filters: { 'CSV files': ['csv'] },
          })
        )?.[0]?.fsPath;
      if (!target) return;
      await vscode.commands.executeCommand('scistack.openPlotPanel', {
        csvPath: target,
        from: 'csv',
      });
    }
  );

  // The Activity Bar "SciStack" view: Runs / Data / Steps tabs over the
  // active session (sidePanel.ts, docs/claude/left-panel.md).
  const sideView = vscode.window.registerWebviewViewProvider(
    SIDE_VIEW_ID,
    new SidePanelProvider(context, sessions, outputChannel),
    { webviewOptions: { retainContextWhenHidden: true } },
  );
  const revealStep = vscode.commands.registerCommand(
    'scistack.revealStep',
    (sessionId?: string, nodeId?: string, variables?: string[], states?: string[]) => {
      const session = sessions.resolveForCommand('revealStep', sessionId);
      if (!session?.dagPanel) {
        outputChannel.appendLine(`[side] revealStep: no canvas open for ${sessionId ?? '(active)'}`);
        return;
      }
      session.dagPanel.reveal();
      session.dagPanel.postMessage({
        method: 'reveal_step',
        params: { node_id: nodeId ?? null, variables: variables ?? [], states: states ?? [] },
      });
      outputChannel.appendLine(`[side] revealStep ${nodeId} → data view (${(states ?? []).join(',') || 'all'})`);
    },
  );
  const cleanUpOutdated = vscode.commands.registerCommand(
    'scistack.cleanUpOutdated',
    (item?: { sessionId?: string }) => {
      const session = sessions.resolveForCommand('cleanUpOutdated', item?.sessionId);
      if (!session?.dagPanel) return;
      session.dagPanel.reveal();
      session.dagPanel.postMessage({ method: 'open_data_view', params: { cleanup: true } });
    },
  );

  context.subscriptions.push(
    openPipeline,
    restartPython,
    switchSession,
    showSessions,
    showMatlabRuns,
    openPlotPanel,
    plotVariable,
    summarizeVariable,
    plotCsv,
    importBundle,
    sideView,
    revealStep,
    cleanUpOutdated,
    outputChannel
  );
}

/**
 * Which session a plot tab should talk to.
 *
 * A CSV needs no database at all, so it gets the plot-only server unless a
 * pipeline explicitly asked for it (plotting a CSV from inside a project is
 * still just a CSV, but the tab is then part of that project's session and
 * closes with it). Everything else needs a real database.
 */
async function sessionForPlot(target: PlotTarget): Promise<Session | undefined> {
  if (target.csvPath && !target.sessionId) {
    return sessions.openPlotOnly();
  }
  const session = sessions.resolveForCommand('openPlotPanel', target.sessionId);
  if (!session) {
    vscode.window.showWarningMessage(
      'SciStack: Open a pipeline first — plotting a variable needs its database.'
    );
    return undefined;
  }
  return session;
}

/**
 * One status bar item, showing the session a Palette command would act on.
 *
 * Not one item per database: three open databases would crowd out everything
 * else in the bar. The previous code created a NEW item on every open and
 * never disposed the old one, so stale database names accumulated there.
 */
function updateStatusBar(): void {
  const active = sessions.active ?? sessions.all()[0];
  if (!active) {
    statusItem?.dispose();
    statusItem = null;
    return;
  }
  if (!statusItem) {
    statusItem = vscode.window.createStatusBarItem(vscode.StatusBarAlignment.Left, 100);
    statusItem.command = 'scistack.switchSession';
  }
  const others = sessions.size - 1;
  statusItem.text = `$(database) SciStack: ${active.label}` + (others > 0 ? ` (+${others})` : '');
  statusItem.tooltip = others > 0
    ? `${active.dbPath}\nClick to switch between ${others + 1} open databases`
    : active.dbPath;
  statusItem.show();
}

export function deactivate() {
  sessions?.disposeAll();
  statusItem?.dispose();
  statusItem = null;
}
