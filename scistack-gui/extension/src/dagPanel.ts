/**
 * DagPanel — manages the Webview panel that hosts the React DAG UI.
 *
 * Responsibilities:
 *   - Creates a WebviewPanel with the React bundle loaded
 *   - Generates HTML with a Content Security Policy (CSP)
 *   - Forwards messages between the Webview ↔ Python process
 *   - Handles panel lifecycle (dispose, reveal)
 */

import { relayGraph } from './sidePanel';
import * as vscode from 'vscode';
import * as path from 'path';
import type { Session } from './session';
import { answerSetPlotTheme, plotThemeHost } from './plotTheme';
import { webviewCsp } from './webviewCsp';
import { isAllowedExternalUrl } from './openExternal';
import { LogSink, sessionSlug } from './sessionCore';
import { runInMatlabTerminal, isMatlabExtensionAvailable, isMatlabTerminalOpen } from './matlabTerminal';
import { MatlabRunTracker } from './matlabRunTracker';
import { matlabHolder, needsMatlabConnectionPrompt } from './matlabConnectionGate';
import {
  STOP_ON_ERROR_FILTERS,
  attachConfiguration,
  comboLabel,
  decideAttach,
  stoppedMessage,
} from './debuggerStatus';

// One debug session per database: `findExistingDebugSession` matches by
// name, so a shared name would let one canvas adopt the other's debugger.
const DEBUG_SESSION_BASE = 'Attach to scistack-gui server';

export class DagPanel {
  private panel: vscode.WebviewPanel;
  private disposables: vscode.Disposable[] = [];
  private disposeCallbacks: (() => void)[] = [];
  private debugSession: vscode.DebugSession | undefined;
  /** The "debugger unavailable" popup is shown once per panel, not per Run. */
  private debugUnavailableWarned = false;
  private watchingStops = false;
  private runningFunction: string | undefined;
  private runningCombo = '';
  /**
   * Which MATLAB runs currently own the DuckDB file lock. Shared with this
   * session's DB file-watcher, which must not refresh the DAG while MATLAB
   * has the database — see MatlabRunTracker. Per panel, i.e. per database:
   * a MATLAB run against one database must not defer the other's refreshes.
   */
  readonly matlabRuns = new MatlabRunTracker();

  /**
   * Which editor group the pipeline canvas lives in. The Plot Studio opens in
   * the SAME group so it becomes a full-width sibling tab rather than a split;
   * reading it from the panel (instead of assuming ViewColumn.One) keeps that
   * true after the user drags the pipeline tab elsewhere.
   */
  get viewColumn(): vscode.ViewColumn | undefined {
    return this.panel.viewColumn;
  }

  /** Called when this panel gains or loses focus — see `onDidChangeActive`. */
  private activeCallbacks: ((active: boolean) => void)[] = [];

  constructor(
    private context: vscode.ExtensionContext,
    /**
     * The database this canvas shows. Read through, never copied: the
     * session's `python` is replaced by a restart, and a panel holding its
     * own reference would keep writing to the old process's destroyed stdin.
     */
    private session: Session,
    private outputChannel: LogSink,
  ) {
    this.panel = vscode.window.createWebviewPanel(
      'scistack.dag',
      // The database is in the tab title because there can be several: with
      // two canvases both called "SciStack Pipeline" the tab bar says
      // nothing about which is which.
      `SciStack — ${session.label}`,
      vscode.ViewColumn.One,
      {
        enableScripts: true,
        retainContextWhenHidden: true,
        localResourceRoots: [
          vscode.Uri.file(path.join(context.extensionPath, 'dist', 'webview')),
        ],
      }
    );

    this.panel.webview.html = this.getHtml();
    // Its fallback modal is a Plot Studio too, so it follows the toggle.
    this.disposeCallbacks.push(plotThemeHost(context.globalState).add(this));

    // Which canvas the user is looking at decides which database a command
    // from the Command Palette or the status bar means.
    this.panel.onDidChangeViewState(
      (e) => {
        for (const cb of this.activeCallbacks) cb(e.webviewPanel.active);
      },
      undefined,
      this.disposables,
    );

    // Forward messages from Webview → Python (or handle host-side methods).
    this.panel.webview.onDidReceiveMessage(
      async (msg: Record<string, unknown>) => {
        const method = msg.method as string;
        if (method === 'report_client_build') {
          // Not answered here: the host adds the extension that loaded this
          // bundle and the verdict, and the forward below takes it to
          // scistack.log (webviewBuild.ts).
          msg = { ...msg, params: this.session.reportWebviewBuild(msg.params as Record<string, unknown> | undefined) };
        }
        // Host-side methods don't go through Python — they drive the VS Code API.
        if (method === 'restart_python') {
          try {
            await vscode.commands.executeCommand('scistack.restartPython');
            this.panel.webview.postMessage({ id: msg.id, result: { ok: true } });
          } catch (err) {
            this.panel.webview.postMessage({
              id: msg.id,
              error: { message: String(err) },
            });
          }
          return;
        }
        if (method === 'set_plot_theme') {
          // Host-side: the preference outlives this webview (see plotTheme.ts).
          await answerSetPlotTheme(
            plotThemeHost(this.context.globalState), msg, this, this.outputChannel,
          );
          return;
        }
        if (method === 'open_plot_panel') {
          // The DAG's right-click ▸ Plot. Opening a tab is a host-side act;
          // the webview cannot create one, and the modal it used to show made
          // the canvas unreachable while a figure was open.
          try {
            await vscode.commands.executeCommand('scistack.openPlotPanel', {
              ...((msg.params ?? {}) as Record<string, unknown>),
              // Name the database outright. A plot opened from THIS canvas
              // must read THIS database, whatever tab was focused last.
              sessionId: this.session.id,
            });
            this.panel.webview.postMessage({ id: msg.id, result: { ok: true } });
          } catch (err) {
            this.panel.webview.postMessage({
              id: msg.id,
              error: { message: String(err) },
            });
          }
          return;
        }
        if (method === 'pick_save_path') {
          // Only the host can show a file dialog; a webview cannot save a file
          // at all, which is why plotly's own camera button fails here.
          try {
            const params = (msg.params ?? {}) as {
              defaultName?: string;
              formats?: string[];
              // "CSV" for the Plot Studio's "Save data"; images otherwise.
              filterName?: string;
            };
            const folder = vscode.workspace.workspaceFolders?.[0]?.uri;
            const uri = await vscode.window.showSaveDialog({
              defaultUri: folder
                ? vscode.Uri.joinPath(folder, params.defaultName ?? 'figure.png')
                : undefined,
              filters: {
                [params.filterName ?? 'Images']: params.formats ?? ['png', 'svg', 'pdf'],
              },
            });
            this.panel.webview.postMessage({
              id: msg.id,
              result: { path: uri?.fsPath ?? null },
            });
          } catch (err) {
            this.panel.webview.postMessage({
              id: msg.id,
              error: { message: String(err) },
            });
          }
          return;
        }
        if (method === 'pick_open_path') {
          // Import a library: pick the .scimodule file, then the folder to
          // unzip it into. Only the host can show an open dialog.
          try {
            const params = (msg.params ?? {}) as {
              folders?: boolean;
              formats?: string[];
              filterName?: string;
              title?: string;
              openLabel?: string;
              defaultPath?: string;
            };
            const uris = await vscode.window.showOpenDialog({
              canSelectFiles: !params.folders,
              canSelectFolders: !!params.folders,
              canSelectMany: false,
              title: params.title,
              openLabel: params.openLabel,
              defaultUri: params.defaultPath
                ? vscode.Uri.file(params.defaultPath)
                : vscode.workspace.workspaceFolders?.[0]?.uri,
              filters: params.folders || !params.formats
                ? undefined
                : { [params.filterName ?? 'Files']: params.formats },
            });
            this.panel.webview.postMessage({
              id: msg.id,
              result: { path: uris?.[0]?.fsPath ?? null },
            });
          } catch (err) {
            this.panel.webview.postMessage({
              id: msg.id,
              error: { message: String(err) },
            });
          }
          return;
        }
        if (method === 'stop_waiting_for_matlab') {
          // The user has decided a run is not coming back. Drop the watcher
          // (no verdict — theirs stands) and resolve the node here, because
          // Python deliberately emits nothing for a run it was told to stop
          // watching.
          try {
            const params = (msg.params ?? {}) as { run_id?: string };
            const runId = params.run_id;
            if (runId) {
              await this.session.python.request('stop_watching_matlab_run', {
                run_id: runId,
              });
              this.matlabRuns.end(runId);
              this.panel.webview.postMessage({
                method: 'run_done',
                params: {
                  run_id: runId,
                  success: false,
                  cancelled: true,
                  duration_ms: 0,
                },
              });
              this.outputChannel.appendLine(
                `stop_waiting_for_matlab: stopped watching ${runId} on request`,
              );
            }
            this.panel.webview.postMessage({ id: msg.id, result: { ok: true } });
          } catch (err) {
            this.panel.webview.postMessage({
              id: msg.id,
              error: { message: String(err) },
            });
          }
          return;
        }
        if (method === 'open_external') {
          // The 🐞 Report bug button (issue #20): a webview cannot open a
          // browser tab, so the host does — for GitHub https links only.
          const url = ((msg.params ?? {}) as { url?: unknown }).url;
          if (!isAllowedExternalUrl(url)) {
            this.outputChannel.appendLine(
              `open_external: refused non-GitHub URL ${String(url).slice(0, 120)}`,
            );
            this.panel.webview.postMessage({
              id: msg.id,
              error: { message: 'Only https://github.com links can be opened.' },
            });
            return;
          }
          try {
            const opened = await vscode.env.openExternal(vscode.Uri.parse(url, true));
            this.outputChannel.appendLine(
              `open_external: ${url.split('?')[0]} (${url.length} chars) opened=${opened}`,
            );
            this.panel.webview.postMessage({ id: msg.id, result: { ok: true, opened } });
          } catch (err) {
            this.outputChannel.appendLine(`open_external: failed: ${String(err)}`);
            this.panel.webview.postMessage({
              id: msg.id,
              error: { message: String(err) },
            });
          }
          return;
        }
        if (method === 'reveal_in_os') {
          // The bug reporter's "Show in folder": the user drags the saved
          // project file from there onto the GitHub issue (issue #20).
          try {
            const filePath = ((msg.params ?? {}) as { path?: unknown }).path;
            if (typeof filePath !== 'string' || filePath === '') {
              throw new Error('reveal_in_os needs a file path');
            }
            await vscode.commands.executeCommand('revealFileInOS', vscode.Uri.file(filePath));
            this.outputChannel.appendLine(`reveal_in_os: ${filePath}`);
            this.panel.webview.postMessage({ id: msg.id, result: { ok: true } });
          } catch (err) {
            this.outputChannel.appendLine(`reveal_in_os: failed: ${String(err)}`);
            this.panel.webview.postMessage({
              id: msg.id,
              error: { message: String(err) },
            });
          }
          return;
        }
        if (method === 'reveal_in_editor') {
          try {
            const params = (msg.params ?? {}) as { file?: string; line?: number };
            const result = await this.revealInEditor(params);
            this.panel.webview.postMessage({ id: msg.id, result });
          } catch (err) {
            this.panel.webview.postMessage({
              id: msg.id,
              error: { message: String(err) },
            });
          }
          return;
        }
        // Single-node runs. Whether this is a MATLAB run is decided by
        // PYTHON (api/run.route_matlab_single_run asks matlab_registry),
        // not by the webview's `language` field — that field used to be the
        // only signal, which is why a MATLAB node clicked in a browser (no
        // extension host to intercept it) fell through to the Python
        // registry and failed. Same call-then-inspect shape as
        // start_pipeline_run below.
        if (method === 'start_run') {
          const params = (msg.params ?? {}) as Record<string, unknown>;
          const language = params.language as string | undefined;
          const functionName = params.function_name as string | undefined;
          const variants = params.variants as unknown[] | undefined;
          this.outputChannel.appendLine(
            `start_run: function=${functionName ?? '<?>'} ` +
            `language=${language ?? 'python'} ` +
            `variants=${variants ? variants.length : 0}`,
          );
          // The debugger has to be attached BEFORE Python spawns the run
          // thread, so this one decision still uses the webview's hint —
          // it only costs a pointless attach if the hint is wrong.
          this.runningFunction = functionName;
          this.runningCombo = '';
          if (language !== 'matlab') {
            await this.ensureDebugAttached();
          }
          try {
            const result = (await this.session.python.request(
              method,
              params,
            )) as { run_id: string; host_execution_required?: boolean; language?: string };
            this.panel.webview.postMessage({ id: msg.id, result });
            if (result.host_execution_required && result.language === 'matlab') {
              await this.handleMatlabRun(result.run_id, params);
            }
          } catch (err) {
            this.panel.webview.postMessage({
              id: msg.id,
              error: { message: String(err) },
            });
          }
          return;
        }
        // Whole-pipeline runs: unlike start_run, the frontend doesn't know
        // up front whether the pipeline scope contains MATLAB steps (it can
        // be a mix of function nodes). Call start_pipeline_run normally and
        // inspect the RESULT — Python's own handler
        // (execution_service.pipeline_has_matlab_steps) already detected
        // this and, instead of spawning its background Python-run thread,
        // returned host_execution_required=true so the SAME run_id can be
        // driven from here instead (mirrors handleMatlabRun's single-node
        // terminal dispatch).
        if (method === 'start_pipeline_run') {
          try {
            const result = (await this.session.python.request(
              method,
              (msg.params ?? {}) as Record<string, unknown>,
            )) as { run_id: string; host_execution_required?: boolean; language?: string };
            this.panel.webview.postMessage({ id: msg.id, result });
            if (result.host_execution_required && result.language === 'matlab') {
              await this.handleMatlabPipelineRun(
                result.run_id,
                (msg.params ?? {}) as Record<string, unknown>,
              );
            }
          } catch (err) {
            this.panel.webview.postMessage({
              id: msg.id,
              error: { message: String(err) },
            });
          }
          return;
        }
        try {
          const result = await this.session.python.request(
            method,
            (msg.params ?? {}) as Record<string, unknown>,
          );
          // The Activity Bar panel shows the canvas's own verdicts (GitHub #28):
          // relayed from the open hypothesis's graph, no endpoint of its own.
          // The backend marks which replies those are (`whole_pipeline`,
          // graph_service.build_graph): any hypothesis tab, never a submodule
          // or Plot Studio's stateless picker build.
          if (method === 'get_pipeline') {
            const graph = result as { whole_pipeline?: boolean; pipeline_id?: string } | null;
            const relay = graph?.whole_pipeline === true;
            console.debug(
              `[side] get_pipeline '${graph?.pipeline_id}' ${relay ? 'relayed' : 'not relayed: not a whole pipeline'}`,
            );
            if (relay) relayGraph(this.session.id, result);
          }
          // Send response back to Webview with the matching id
          this.panel.webview.postMessage({
            id: msg.id,
            result,
          });
        } catch (err) {
          this.panel.webview.postMessage({
            id: msg.id,
            error: { message: String(err) },
          });
        }
      },
      undefined,
      this.disposables,
    );

    this.panel.onDidDispose(() => {
      this.disposables.forEach(d => d.dispose());
      for (const cb of this.disposeCallbacks) cb();
    }, null, this.disposables);
  }

  /**
   * Open a file in an editor column beside the DAG panel and reveal the given line.
   * `line` is 1-based (matching inspect.getsourcelines).
   *
   * UNC paths (`\\server\share\...`) are handled via explicit
   * `Uri.from({scheme:'file', authority, path})` construction because
   * `Uri.file()` has historically had edge cases with UNC canonicalization
   * on Windows. Errors are logged to the output channel before being
   * returned, so failures are visible even when the webview silently
   * swallows the error response.
   */
  private async revealInEditor(
    params: { file?: string; line?: number },
  ): Promise<{ ok: boolean; error?: string }> {
    const { file, line } = params;
    this.outputChannel.appendLine(`reveal_in_editor: file=${file} line=${line}`);
    if (!file) return { ok: false, error: 'No file path provided.' };

    const uri = this.buildFileUri(file);
    this.outputChannel.appendLine(`reveal_in_editor: resolved uri=${uri.toString()}`);

    let doc: vscode.TextDocument;
    try {
      doc = await vscode.workspace.openTextDocument(uri);
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      this.outputChannel.appendLine(
        `reveal_in_editor: openTextDocument failed for ${uri.toString()}: ${msg}`,
      );
      return { ok: false, error: `openTextDocument failed: ${msg}` };
    }

    const zeroBased = Math.max(0, (line ?? 1) - 1);
    const selection = new vscode.Range(zeroBased, 0, zeroBased, 0);
    let editor: vscode.TextEditor;
    try {
      editor = await vscode.window.showTextDocument(doc, {
        viewColumn: vscode.ViewColumn.Beside,
        preserveFocus: false,
        selection,
      });
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      this.outputChannel.appendLine(
        `reveal_in_editor: showTextDocument failed for ${uri.toString()}: ${msg}`,
      );
      return { ok: false, error: `showTextDocument failed: ${msg}` };
    }

    // Belt-and-suspenders: explicitly center the range in case the editor was
    // already open (selection in showTextDocument only applies on first open).
    editor.revealRange(selection, vscode.TextEditorRevealType.InCenter);
    return { ok: true };
  }

  /**
   * Build a file URI, handling Windows UNC paths (`\\server\share\path`)
   * explicitly. `vscode.Uri.file` accepts UNC but its canonicalization has
   * known edge cases; constructing via `Uri.from` with an explicit
   * authority removes that ambiguity.
   */
  private buildFileUri(file: string): vscode.Uri {
    if (file.startsWith('\\\\') || file.startsWith('//')) {
      // Strip the leading `\\` or `//`, split into authority + path.
      const rest = file.replace(/^[\\/]{2}/, '');
      const slashIdx = rest.search(/[\\/]/);
      if (slashIdx > 0) {
        const authority = rest.substring(0, slashIdx);
        // Normalize backslashes → forward slashes for the path portion and
        // prepend a leading slash as required by file URIs.
        const pathPart = '/' + rest.substring(slashIdx + 1).replace(/\\/g, '/');
        return vscode.Uri.from({ scheme: 'file', authority, path: pathPart });
      }
    }
    return vscode.Uri.file(file);
  }

  /**
   * Gate a MATLAB Run click on MATLAB actually being connected — see
   * matlabConnectionGate.ts. Returns true if the caller must stop and
   * report the click as connect-only (cancelled) instead of generating and
   * dispatching a command.
   *
   * Interim fix for problem P2 in plan-matlab-terminal-run-tracking.md:
   * this only catches the cold-start case (no MATLAB terminal yet). A real
   * run that fails after MATLAB is already connected still reports success
   * — that needs the deferred Stage 2 fix (MATLAB-written run markers).
   */
  private async gateOnMatlabConnection(): Promise<boolean> {
    if (!needsMatlabConnectionPrompt(isMatlabExtensionAvailable(), isMatlabTerminalOpen())) {
      return false;
    }
    const choice = await vscode.window.showInformationMessage(
      'MATLAB is not connected to VS Code yet. Connect now, then click Run again once MATLAB is ready.',
      'Connect',
      'Cancel',
    );
    if (choice === 'Connect') {
      await vscode.commands.executeCommand('matlab.openCommandWindow');
      this.outputChannel.appendLine(
        'gateOnMatlabConnection: opened the MATLAB command window — connecting, not dispatching a run',
      );
    } else {
      this.outputChannel.appendLine('gateOnMatlabConnection: user declined to connect');
    }
    return true;
  }

  /**
   * Refuse a MATLAB run while another database owns the engine.
   *
   * There is one MATLAB process per VS Code window, and a SciStack run
   * points it at one database with `configure_database` before doing
   * anything else — so two sessions dispatching at once do not run in
   * parallel. The second script repoints the engine mid-run and the first
   * run's remaining `for_each` calls write into the other project's
   * database. Both writes are well-formed, so nothing downstream can
   * detect it; the only place to stop it is before the script is generated.
   *
   * Returns true when the caller must stop (having told the user which
   * database to wait for). The decision itself is
   * `matlabConnectionGate.matlabHolder`, which is unit-tested.
   *
   * **Only the shared engine is gated.** MATLAB is not one process per
   * window in general — `matlab_sidecar._sidecar` is a *process* singleton
   * and every session has its own Python server, so every session already
   * has its own sidecar MATLAB. Two databases running through sidecars are
   * as independent as two Python runs and are never blocked here. What IS
   * shared is the MathWorks extension's terminal: it owns one MATLAB per
   * VS Code window, which is its design, not ours. Hence
   * `MatlabRunTracker.sharedEngineActive` rather than `isActive`.
   *
   * **Coverage, for the tier that is gated.** `handleMatlabRun` calls
   * `finish(true)` as soon as a terminal-tier script is sent, because
   * nothing tells the extension when a MATLAB *terminal* run ends. So two
   * Run clicks in quick succession are caught; clicking Run in database B
   * ten seconds into a two-minute terminal run in A is not, and B's
   * `configure_database` will repoint the engine under A. The real fix is
   * run markers written by MATLAB itself — Stage 2 of
   * `.claude/plan-matlab-terminal-run-tracking.md`, still deferred. A user
   * who needs genuinely parallel MATLAB runs today can have them: that is
   * what the sidecar tier already is.
   *
   * The separate half of this problem — two sessions writing one temp
   * script file — is fixed unconditionally by the per-session filename
   * (`sessionCore.sessionSlug`), which needs no tracking at all.
   */
  private async refuseIfMatlabBusyElsewhere(): Promise<boolean> {
    const holder = matlabHolder(
      this.session.manager.everything().map((s) => ({
        id: s.id,
        label: s.label,
        // The SHARED engine only — a sidecar run is this session's own
        // MATLAB process and blocks nobody.
        matlabBusy: s.dagPanel?.matlabRuns.sharedEngineActive ?? false,
      })),
      this.session.id,
    );
    if (!holder) return false;

    const message =
      `SciStack: MATLAB is running ${holder} right now. ` +
      `One MATLAB session can only be pointed at one database at a time — ` +
      `wait for that run to finish, then click Run again.`;
    this.outputChannel.appendLine(
      `refuseIfMatlabBusyElsewhere: ${this.session.label} blocked — MATLAB is held by ${holder}`,
    );
    await vscode.window.showWarningMessage(message);
    return true;
  }

  /**
   * Hand the run to Python's watcher, which is the thing that will tell us
   * how it ended.
   *
   * This is what replaces `finish(true)` on dispatch. Until now a terminal
   * or clipboard run reported success the moment the text left here — before
   * MATLAB had executed a line, and whether or not it then failed. Python
   * watches two signals it can actually observe (the run's own markers, and
   * who holds the DuckDB file) and pushes a real `run_done` on the same
   * run_id, through the same channel the sidecar tier already uses.
   *
   * Returns whether the run is now being watched. False means we must fall
   * back to the old behaviour rather than leave the node spinning for ever —
   * a node that never resolves is worse than one that resolves optimistically.
   */
  private async watchMatlabRun(runId: string, label: string, nodeId?: string): Promise<boolean> {
    try {
      await this.session.python.request('watch_matlab_terminal_run', {
        run_id: runId,
        label,
        // So the run's failures (from its .done marker) land on this node.
        node_id: nodeId ?? null,
      });
      this.outputChannel.appendLine(
        `watchMatlabRun: ${runId} handed to the run watcher — ` +
        `the node resolves when MATLAB reports, not now`,
      );
      return true;
    } catch (err) {
      this.outputChannel.appendLine(
        `watchMatlabRun: could not watch ${runId} (${err}) — ` +
        `falling back to resolving on dispatch`,
      );
      return false;
    }
  }

  /**
   * Stage 4 fallback ladder for an already-generated MATLAB command:
   * MathWorks terminal (Tier 2 — real breakpoint debugging) -> standalone
   * sidecar (Tier 3 — Python-driven, real run_output/run_done via the
   * notify channel; requires a run_id) -> clipboard (last resort).
   *
   * Returns which tier actually served the command. Callers need this:
   * the terminal and clipboard tiers aren't tracked by anything else, so
   * the caller must synthesize its own run_done; the sidecar tier is
   * driven by Python's start_matlab_sidecar_run
   * (_run_matlab_command_in_thread), which pushes a REAL run_done once
   * MATLAB actually finishes — synthesizing one here would show "done"
   * before it's actually done.
   */
  private async dispatchMatlabCommand(
    command: string,
    runId: string | undefined,
    warnings: string[] | undefined,
  ): Promise<'terminal' | 'sidecar' | 'clipboard'> {
    const sent = await runInMatlabTerminal(
      command,
      this.outputChannel,
      sessionSlug(this.session.id),
    );
    if (sent) {
      // The window's one MathWorks MATLAB is now this database's, as far as
      // anything here can tell — see MatlabRunTracker.noteSharedEngine.
      if (runId) this.matlabRuns.noteSharedEngine(runId);
      this.outputChannel.appendLine('dispatchMatlabCommand: sent to MATLAB terminal');
      vscode.window.showInformationMessage('Running in MATLAB terminal...');
      return 'terminal';
    }

    if (runId) {
      try {
        const sidecarResult = await this.session.python.request(
          'start_matlab_sidecar_run',
          { command, run_id: runId, warnings: warnings ?? [] },
        ) as { run_id: string; sidecar_available: boolean };
        if (sidecarResult.sidecar_available) {
          this.outputChannel.appendLine(
            'dispatchMatlabCommand: dispatched via standalone MATLAB sidecar',
          );
          vscode.window.showInformationMessage(
            'Running via standalone MATLAB sidecar...',
          );
          return 'sidecar';
        }
        this.outputChannel.appendLine(
          'dispatchMatlabCommand: sidecar unavailable (matlab not on PATH)',
        );
      } catch (err) {
        this.outputChannel.appendLine(
          `dispatchMatlabCommand: sidecar dispatch failed: ${err}`,
        );
      }
    }

    // Destined for the same shared MATLAB the terminal tier uses — the
    // user pastes it there — so it counts as occupying it.
    if (runId) this.matlabRuns.noteSharedEngine(runId);
    await vscode.env.clipboard.writeText(command);
    this.outputChannel.appendLine(
      'dispatchMatlabCommand: no MATLAB terminal or sidecar available, copied to clipboard',
    );
    vscode.window.showInformationMessage(
      'MATLAB command copied to clipboard. Paste into MATLAB to run.'
    );
    return 'clipboard';
  }

  /**
   * Handle "Run" for a MATLAB function: generate the command, then run it
   * through the Stage 4 fallback ladder (terminal -> sidecar -> clipboard).
   *
   * The JSON-RPC response for `start_run` has already been sent by the
   * caller (Python answered it with `host_execution_required`), so this
   * only emits run_output/run_done on `runId` — exactly like
   * handleMatlabPipelineRun.
   */
  private async handleMatlabRun(
    runId: string,
    params: Record<string, unknown>,
  ): Promise<void> {
    const functionName = params.function_name as string | undefined;
    this.outputChannel.appendLine(
      `handleMatlabRun: requesting generate_matlab_command for ${functionName ?? '<?>'}`,
    );
    const finish = (success: boolean, cancelled = false) => {
      this.matlabRuns.end(runId);
      this.panel.webview.postMessage({
        method: 'run_done',
        params: { run_id: runId, success, duration_ms: 0, cancelled },
      });
    };

    if (await this.gateOnMatlabConnection()) {
      finish(false, true);
      return;
    }
    if (await this.refuseIfMatlabBusyElsewhere()) {
      finish(false, true);
      return;
    }

    this.beginMatlabRun(runId);
    try {
      const result = await this.session.python.request(
        'generate_matlab_command',
        // run_id is what makes the generated script report for itself: the
        // generator emits scidb.run_marker calls only for a run something
        // is watching (a preview or a clipboard copy passes none).
        { ...params, run_id: runId },
      ) as { command: string };
      const command = result.command;
      this.outputChannel.appendLine(
        `handleMatlabRun: got command (${command.length} chars)`,
      );

      const tier = await this.dispatchMatlabCommand(command, runId, undefined);

      // Hand it to the watcher rather than declaring it done. A terminal or
      // clipboard run that Python is watching resolves when MATLAB actually
      // reports; only a run nobody can watch falls back to the old
      // resolve-on-dispatch, because a node that never resolves is worse
      // than one that resolves optimistically.
      if (tier !== 'sidecar') {
        const watched = await this.watchMatlabRun(
          runId, functionName ?? runId, params.node_id as string | undefined,
        );
        if (!watched) finish(true);
      }
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      this.outputChannel.appendLine(`handleMatlabRun: failed: ${msg}`);
      this.panel.webview.postMessage({
        method: 'run_output',
        params: { run_id: runId, text: `Error: ${msg}\n` },
      });
      // Reset the running state on error so the button doesn't stay stuck.
      finish(false);
    }
  }

  /**
   * Note that a MATLAB run owns the database from here until its run_done.
   *
   * MATLAB holds the DuckDB file lock for the whole run, and the GUI drops
   * its own lock between requests specifically so that can happen (see
   * scistack_gui/db.py). Refreshing the DAG during that window means RPCs
   * that can only fail, so `extension.ts`'s DB file-watcher consults
   * `matlabRuns` before broadcasting `dag_updated`.
   */
  private beginMatlabRun(runId: string): void {
    this.matlabRuns.begin(runId);
    this.outputChannel.appendLine(
      `MATLAB run ${runId} in flight — DAG refreshes deferred until it finishes`,
    );
  }

  /**
   * Handle host-side execution for a whole MATLAB-containing pipeline run.
   * Python's start_pipeline_run already detected the MATLAB step(s)
   * (execution_service.pipeline_has_matlab_steps) and, instead of spawning
   * its own background thread, returned host_execution_required=true —
   * this generates the whole-pipeline script and dispatches it exactly the
   * way handleMatlabRun does for a single node, tagging run_output/run_done
   * with the SAME run_id the frontend's PipelineRunController is already
   * listening on (so the existing run console just works).
   */
  private async handleMatlabPipelineRun(
    runId: string,
    params: Record<string, unknown>,
  ): Promise<void> {
    const pipelineId = params.pipeline_id as string | undefined;
    this.outputChannel.appendLine(
      `handleMatlabPipelineRun: requesting generate_matlab_pipeline_command for ` +
      `${pipelineId ?? '<?>'} (run_id=${runId})`,
    );

    const emit = (text: string) => {
      this.panel.webview.postMessage({
        method: 'run_output',
        params: { run_id: runId, text },
      });
    };
    const finish = (success: boolean, cancelled = false) => {
      this.matlabRuns.end(runId);
      this.panel.webview.postMessage({
        method: 'run_done',
        params: { run_id: runId, success, duration_ms: 0, cancelled },
      });
    };

    if (await this.gateOnMatlabConnection()) {
      emit('MATLAB is not connected yet — connect, then click Run again once it is ready.\n');
      finish(false, true);
      return;
    }
    if (await this.refuseIfMatlabBusyElsewhere()) {
      emit('MATLAB is busy with another database — wait for that run to finish.\n');
      finish(false, true);
      return;
    }

    this.beginMatlabRun(runId);
    try {
      const result = await this.session.python.request(
        'generate_matlab_pipeline_command',
        { ...params, run_id: runId },
      ) as { command: string; warnings?: string[] };
      const command = result.command;
      this.outputChannel.appendLine(
        `handleMatlabPipelineRun: got command (${command.length} chars)`,
      );
      for (const w of result.warnings ?? []) {
        emit(`⚠ ${w}\n`);
      }

      const tier = await this.dispatchMatlabCommand(command, runId, result.warnings);

      if (tier !== 'sidecar') {
        if (tier === 'terminal') {
          emit('▶ Sent whole-pipeline script to MATLAB terminal...\n');
        } else {
          emit('MATLAB pipeline script copied to clipboard. Paste into MATLAB to run.\n');
        }
        // Same as the single-node path: the watcher owns the verdict now.
        // The sidecar tier reports for itself through the notify channel.
        const watched = await this.watchMatlabRun(runId, pipelineId ?? runId);
        if (!watched) finish(true);
      }
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      this.outputChannel.appendLine(`handleMatlabPipelineRun: failed: ${msg}`);
      emit(`Error: ${msg}\n`);
      finish(false);
    }
  }

  /**
   * Post a notification message to the Webview (from Python push notifications).
   */
  postMessage(msg: Record<string, unknown>): void {
    this.panel.webview.postMessage(msg);
  }

  /**
   * Ensure a debugpy attach session is active before a Run begins, so
   * breakpoints inside user functions get hit. No-op if scistack.debug is
   * disabled or a session is already attached.
   */
  async ensureDebugAttached(): Promise<void> {
    const cfg = vscode.workspace.getConfiguration('scistack');
    if (!cfg.get<boolean>('debug', false)) return;
    if (this.debugSession) {
      await this.applyStopOnError();
      return;
    }

    // Also check VS Code's own list in case the user started the session
    // manually (e.g. via F5) — avoid creating a duplicate.
    const existing = this.findExistingDebugSession();
    if (existing) {
      this.debugSession = existing;
      await this.applyStopOnError();
      return;
    }

    // Attach only to a listener the server says is running; the port is the
    // one it reports (this session's own — two servers cannot share one).
    const decision = decideAttach(
      true,
      this.session.python.debuggerStatus,
      this.session.debugPort ?? cfg.get<number>('debugPort', 5678),
    );
    if (!decision.attach) {
      if (decision.message) {
        this.outputChannel.appendLine(decision.message);
        if (!this.debugUnavailableWarned) {
          this.debugUnavailableWarned = true;
          vscode.window.showWarningMessage(decision.message);
        }
      }
      return;
    }
    const port = decision.port;
    const folder = this.session.projectRoot
      ? vscode.workspace.getWorkspaceFolder(vscode.Uri.file(this.session.projectRoot))
      : vscode.workspace.workspaceFolders?.[0];
    this.watchForStops();
    const started = await vscode.debug.startDebugging(
      folder,
      attachConfiguration(this.debugSessionName(), port),
    );
    if (!started) {
      this.outputChannel.appendLine(
        'Warning: failed to start debugpy attach session. ' +
        'Is the server running with scistack.debug enabled?'
      );
      return;
    }
    // startDebugging resolves true but doesn't return the session; capture it.
    this.debugSession =
      vscode.debug.activeDebugSession ?? this.findExistingDebugSession();
    await this.applyStopOnError();
  }

  /**
   * Ask the session to stop on the line where the user's function raises
   * (VS Code's "User Uncaught Exceptions"). VS Code sends its own checkboxes
   * when a session starts and again when breakpoints change, so this is sent
   * after each, and before each Run. Failing only loses the stop, so it is
   * logged, not raised.
   */
  private async applyStopOnError(): Promise<void> {
    const cfg = vscode.workspace.getConfiguration('scistack');
    const session = this.debugSession;
    if (!session || !cfg.get<boolean>('debugStopOnError', true)) return;
    try {
      await session.customRequest('setExceptionBreakpoints', {
        filters: STOP_ON_ERROR_FILTERS,
      });
      this.outputChannel.appendLine(
        `[debugger] stop on error: ${STOP_ON_ERROR_FILTERS.join(', ')} set on ${session.name}`,
      );
    } catch (err) {
      this.outputChannel.appendLine(`[debugger] could not set stop on error: ${String(err)}`);
    }
  }

  /**
   * Once per panel: say which combination the debugger stopped on, and keep
   * the stop setting after VS Code re-sends its breakpoints.
   */
  private watchForStops(): void {
    if (this.watchingStops) return;
    this.watchingStops = true;
    const name = this.debugSessionName();
    const tracker = vscode.debug.registerDebugAdapterTrackerFactory('debugpy', {
      createDebugAdapterTracker: session =>
        session.name !== name
          ? undefined
          : {
              onDidSendMessage: (message: {
                type?: string;
                event?: string;
                body?: { reason?: string };
              }) => {
                if (
                  message.type !== 'event' ||
                  message.event !== 'stopped' ||
                  message.body?.reason !== 'exception'
                ) {
                  return;
                }
                const text = stoppedMessage(this.runningFunction, this.runningCombo);
                this.outputChannel.appendLine(`[debugger] ${text}`);
                vscode.window.showInformationMessage(text);
              },
            },
    });
    const breakpoints = vscode.debug.onDidChangeBreakpoints(() => {
      void this.applyStopOnError();
    });
    this.disposables.push(tracker, breakpoints);
  }

  /** The combination a run is on, for the stop message (from `run_progress`). */
  noteRunProgress(params: Record<string, unknown>): void {
    if (params.event !== 'combo_start') return;
    this.runningCombo = comboLabel(params.metadata);
  }

  /**
   * Detach the debug session (called when run_done arrives).
   */
  async stopDebugSession(): Promise<void> {
    const session = this.debugSession ?? this.findExistingDebugSession();
    this.debugSession = undefined;
    if (session) {
      await vscode.debug.stopDebugging(session);
    }
  }

  private findExistingDebugSession(): vscode.DebugSession | undefined {
    const active = vscode.debug.activeDebugSession;
    if (active && active.name === this.debugSessionName()) return active;
    return undefined;
  }

  /** This canvas's debug session name — see DEBUG_SESSION_BASE. */
  private debugSessionName(): string {
    return `${DEBUG_SESSION_BASE} (${this.session.label})`;
  }

  /**
   * Reveal the panel if it's hidden.
   *
   * In its own column, not ViewColumn.One: with several canvases open the
   * user may well have dragged one into a split, and revealing it into
   * column one would move their tab for them.
   */
  reveal(): void {
    this.panel.reveal(this.panel.viewColumn ?? vscode.ViewColumn.One);
  }

  /** Close this canvas. Its dispose callbacks close the session with it. */
  dispose(): void {
    this.panel.dispose();
  }

  /**
   * Register a callback for when the panel is disposed.
   */
  onDidDispose(callback: () => void): void {
    this.disposeCallbacks.push(callback);
  }

  /**
   * Register a callback for when this panel gains or loses focus.
   *
   * This is how a Command Palette invocation finds its database: with two
   * canvases open, "the one you are looking at" is the only sensible
   * default, and nothing else in VS Code reports it for a webview.
   */
  onDidChangeActive(callback: (active: boolean) => void): void {
    this.activeCallbacks.push(callback);
  }

  private getHtml(): string {
    const webviewDir = path.join(this.context.extensionPath, 'dist', 'webview');
    const webview = this.panel.webview;

    // Resolve the built JS and CSS assets
    const scriptUri = webview.asWebviewUri(
      vscode.Uri.file(path.join(webviewDir, 'index.js'))
    );
    const styleUri = webview.asWebviewUri(
      vscode.Uri.file(path.join(webviewDir, 'index.css'))
    );

    // CSP nonce for inline scripts
    const nonce = getNonce();

    // Which database this canvas belongs to, injected rather than fetched.
    // The header used to learn the name from a single `get_info` on mount,
    // so a panel that was re-pointed at another database kept showing the
    // old filename (reported 2026-09-22). One canvas per database makes that
    // impossible, and reading the name from here makes it impossible twice
    // over — plus there is no "loading…" flash. JSON.stringify, not
    // interpolation: a path must not be able to break out of the script tag.
    const session = JSON.stringify({
      id: this.session.id,
      dbName: this.session.label,
      dbPath: this.session.dbPath,
    });

    return `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <meta http-equiv="Content-Security-Policy"
        content="${webviewCsp(webview.cspSource, nonce)}" />
  <link rel="stylesheet" href="${styleUri}" />
  <title>SciStack — ${this.session.label}</title>
  <style>
    html, body, #root {
      margin: 0;
      padding: 0;
      width: 100%;
      height: 100%;
      overflow: hidden;
    }
  </style>
</head>
<body>
  <div id="root"></div>
  <script nonce="${nonce}">window.__SCISTACK_SESSION__ = ${session};</script>
  <script nonce="${nonce}">${plotThemeHost(this.context.globalState).initScript()}</script>
  <script nonce="${nonce}" src="${scriptUri}"></script>
</body>
</html>`;
  }
}

function getNonce(): string {
  let text = '';
  const possible = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789';
  for (let i = 0; i < 32; i++) {
    text += possible.charAt(Math.floor(Math.random() * possible.length));
  }
  return text;
}
