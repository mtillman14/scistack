/**
 * Session — one open database, and everything that belongs to it.
 *
 * A session owns a Python server process, the pipeline canvas webview, the
 * `.duckdb` file watcher, the plot tabs opened from that canvas, and the
 * debugpy port they use. Opening a second database opens a second session;
 * they share only the Output Channel (§ `prefixedLog`) and the status bar.
 *
 * Why a process per database, rather than one server serving several: the
 * Python backend is pervasively process-global — `db._db`, `registry._functions`
 * and `_config`, `config._project_root_hint`, plus `scifor.set_schema` and
 * `scidb.configure_database` below it. Threading a session object through all
 * of that would be a rewrite of layers that have no reason to know the GUI
 * has tabs; spawning `scistack_gui.server --db <path>` twice gets the same
 * isolation from the operating system for free. Everything a session writes
 * outside its own process is already keyed to the database file — `scistack.log`
 * (`scidb.log.log_path_for`), `<db>.layout.json`, and the pipeline/intent
 * tables inside the database itself — so two sessions never collide there.
 *
 * The one thing two sessions must NOT do is open the same file: DuckDB is
 * single-writer, so `SessionManager.open` reveals an existing session rather
 * than starting a second server for it.
 */

import * as path from 'path';
import * as vscode from 'vscode';
import { DagPanel } from './dagPanel';
import { relayNotice } from './sidePanel';
import { FailureReporter, logPathFor } from './failureReporter';
import { PanelRegistry } from './panelRegistry';
import { PlotPanel } from './plotPanel';
import { PythonProcess } from './pythonProcess';
import { startupStatusMessage } from './startupStatus';
import { checkServerVersion } from './versionCheck';
import { ExtensionIdentity, prepareBuildReport } from './webviewBuild';
import { buildPlotOnlyServerArgs, buildServerArgs } from './serverArgs';
import { declarationText } from './schemaKeysText';
import type { SchemaDeclaration } from './schemaKeysText';
import {
  LogSink,
  SessionRegistry,
  SessionResolution,
  prefixedLog,
  projectRootForDb,
  sessionIdForDb,
  sessionLabel,
} from './sessionCore';
import {
  diagnoseStartupFailure,
  probeInterpreter,
  StartupAction,
  StartupDiagnosis,
} from './startupDiagnostics';
import { DbRevision, ForeignWrites } from './ownWrites';

/** Debounce for the `.duckdb` file watcher, ms. */
const DB_WATCH_DEBOUNCE_MS = 2000;

/** Label for the session that has no database (CSV plotting). */
const PLOT_ONLY_LABEL = 'plot-only';

export class Session {
  /** The pipeline canvas. Undefined for a plot-only session. */
  dagPanel: DagPanel | undefined;

  /**
   * The plot tabs opened from this session.
   *
   * Per session, not static: a `plot_save_complete` from one database
   * delivered into another database's tab would re-enable the wrong Save
   * button. That is the same failure `panelRegistry.ts` documents, one level
   * up — a registry with nothing to scope it to.
   */
  readonly plots = new PanelRegistry();

  /** Problems-panel entries + error notification for this session's runs;
   *  created on the first run_done, disposed (entries cleared) on close. */
  private failureReporter: FailureReporter | undefined;

  private watcher: vscode.FileSystemWatcher | undefined;
  private watchDebounce: ReturnType<typeof setTimeout> | undefined;
  /** The newest revision another process wrote that the canvas has drawn,
   *  from the database's commit log, so the watcher skips this server's own
   *  writes (#23, G2). */
  private readonly foreignWrites = new ForeignWrites();
  private disposed = false;

  private constructor(
    readonly manager: SessionManager,
    readonly id: string,
    /** Empty for a plot-only session, which has no database. */
    readonly dbPath: string,
    readonly label: string,
    readonly projectRoot: string | undefined,
    readonly log: LogSink,
    readonly debugPort: number | undefined,
    /** Replaced by `restart`, so panels must read it rather than cache it. */
    public python: PythonProcess,
  ) {}

  get isPlotOnly(): boolean {
    return this.dbPath === '';
  }

  /** Build a session around an already-ready server process. */
  static adopt(args: {
    manager: SessionManager;
    id: string;
    dbPath: string;
    label: string;
    projectRoot: string | undefined;
    log: LogSink;
    debugPort: number | undefined;
    python: PythonProcess;
  }): Session {
    return new Session(
      args.manager,
      args.id,
      args.dbPath,
      args.label,
      args.projectRoot,
      args.log,
      args.debugPort,
      args.python,
    );
  }

  /**
   * A panel's `report_client_build`: log which bundle it runs and where it
   * was loaded from, warn if it is from another release than this session's
   * server, and return the params to forward to Python for scistack.log.
   * Both panels call this; neither words the line or decides the verdict.
   */
  reportWebviewBuild(raw: Record<string, unknown> | undefined): Record<string, unknown> {
    const report = prepareBuildReport(
      raw, this.manager.extensionIdentity(), this.python.serverVersion,
    );
    this.log.appendLine(report.line);
    if (report.verdict.kind === 'mismatch') {
      this.manager.warnStaleWebviewOnce(report.verdict.message);
    }
    return report.params;
  }

  /**
   * Deliver a push notification from this session's server to this
   * session's panels (the left panel's list included) — and to nothing else.
   */
  route(method: string, params: Record<string, unknown>): void {
    const plotPanels = this.plots.send({ method, params });
    if (method.startsWith('plot_save_')) {
      // "backend emitted it, 0 panels received it" is the only visible
      // symptom of a routing regression here.
      this.log.appendLine(
        `[notify] ${method} (job=${params.job_id}) → ${plotPanels} plot panel(s)`,
      );
    }
    relayNotice(this.id, method, params);
    if (!this.dagPanel) return;
    this.dagPanel.postMessage({ method, params });
    if (method === 'run_start' && typeof params.run_id === 'string') {
      // The server is about to write; its own run_done + dag_updated will
      // refresh the canvas, so the file watcher must stay quiet until then.
      this.dagPanel.matlabRuns.beginPythonRun(params.run_id);
    }
    if (method === 'run_progress') {
      this.dagPanel.noteRunProgress(params);
    }
    if (method === 'run_done') {
      this.dagPanel.stopDebugSession();
      this.failures().onRunDone(params);
      // Sidecar-driven MATLAB runs end here; the tracker fires the
      // all-finished callback once the last one clears.
      this.dagPanel.matlabRuns.end(
        params.run_id as string | undefined, params.refresh_follows === true,
      );
    }
  }

  private failures(): FailureReporter {
    if (!this.failureReporter) {
      this.failureReporter = new FailureReporter(
        this.id,
        this.log,
        logPathFor(this.dbPath),
        nodeId => this.dagPanel?.postMessage({
          method: 'show_failures',
          params: { node_id: nodeId ?? null },
        }),
      );
    }
    return this.failureReporter;
  }

  /**
   * Watch this session's `.duckdb` for external writes (MATLAB, another
   * tool) and refresh the canvas when they settle.
   */
  startDbWatcher(): void {
    if (this.isPlotOnly) return;
    this.stopDbWatcher();
    const pattern = new vscode.RelativePattern(
      path.dirname(this.dbPath),
      path.basename(this.dbPath) + '*',
    );
    this.watcher = vscode.workspace.createFileSystemWatcher(pattern);
    const onChange = (uri: vscode.Uri) => this.onDbFileChanged(uri);
    this.watcher.onDidChange(onChange);
    this.watcher.onDidCreate(onChange);
    // The canvas is about to draw the database as it is now.
    void this.noteDrawnRevision('session start');
  }

  /** Changes seen inside the current debounce window, for the log line.
   *  Since canvas-as-document (Stage 0a) the GUI's OWN layout writes land in
   *  the .duckdb too, so this watcher also fires ~2 s after every drop/drag;
   *  a suspected cause of placed nodes/edges vanishing briefly (2026-10-22,
   *  see frontend DAG/canvasRefreshLog.ts). */
  private watchBurst: { count: number; files: Set<string>; firstAt: number } | undefined;

  private onDbFileChanged(uri?: vscode.Uri): void {
    if (this.watchDebounce) clearTimeout(this.watchDebounce);
    if (!this.watchBurst) this.watchBurst = { count: 0, files: new Set(), firstAt: Date.now() };
    this.watchBurst.count += 1;
    if (uri) this.watchBurst.files.add(path.basename(uri.fsPath));
    this.watchDebounce = setTimeout(() => {
      this.watchDebounce = undefined;
      const burst = this.watchBurst;
      this.watchBurst = undefined;
      const burstText = burst
        ? ` [${burst.count} change event(s) to ${[...burst.files].join(', ') || '?'} over ` +
          `${Date.now() - burst.firstAt} ms incl. ${DB_WATCH_DEBOUNCE_MS} ms debounce]`
        : '';
      if (!this.dagPanel) return;
      // MATLAB writes to the WAL throughout a run, not just at the end. A
      // refresh now would fire graph RPCs at a database MATLAB currently
      // holds the file lock on, and every one of them can only fail — so
      // the tracker remembers the change and we refresh once it lets go.
      if (!this.dagPanel.matlabRuns.noteDbChange()) {
        if (!this.dagPanel.matlabRuns.isActive) {
          this.log.appendLine(
            'DuckDB file changed during this session\'s own Python run — ' +
            'skipping the watcher refresh; the run\'s dag_updated follows run_done' + burstText,
          );
          return;
        }
        this.log.appendLine(
          'DuckDB file changed while MATLAB owns the database — ' +
          'deferring DAG refresh until the run finishes' + burstText,
        );
        return;
      }
      // The server already refreshed the canvas for its own write (#23):
      // the commit log says whether anyone else wrote since the last draw.
      void this.refreshIfForeignWrite(burstText);
    }, DB_WATCH_DEBOUNCE_MS);
  }

  /** Read the commit log; undefined (logged) when the server cannot. */
  private async readDbRevision(why: string): Promise<DbRevision | undefined> {
    try {
      return (await this.python.request('get_db_revision', {})) as DbRevision;
    } catch (err) {
      this.log.appendLine(`commit log unreadable (${why}): ${err instanceof Error ? err.message : err}`);
      return undefined;
    }
  }

  /** Refresh the canvas only when another process committed since the last draw (G2). */
  private async refreshIfForeignWrite(burstText: string): Promise<void> {
    const rev = await this.readDbRevision('db watcher');
    if (this.disposed || !this.dagPanel) return;
    if (rev === undefined) {
      // Cannot tell whose write it was (the file may be busy): refresh, as
      // an unknown write always did.
      this.log.appendLine('DuckDB file changed, writer unknown — refreshing DAG' + burstText);
      this.dagPanel.postMessage({ method: 'dag_updated', params: { source: 'db_watcher' } });
      return;
    }
    const decision = this.foreignWrites.decide(rev);
    if (!decision.refresh) {
      this.log.appendLine(
        `DuckDB file changed: ${decision.reason} — skipping the watcher refresh` + burstText,
      );
      return;
    }
    this.log.appendLine(`DuckDB file changed: ${decision.reason} — refreshing DAG` + burstText);
    this.dagPanel.postMessage({ method: 'dag_updated', params: { source: 'db_watcher' } });
  }

  /** The canvas now shows the database as it is: record the foreign revision it drew. */
  private async noteDrawnRevision(why: string): Promise<void> {
    const rev = await this.readDbRevision(why);
    if (rev === undefined || this.disposed) return;
    this.foreignWrites.noteDrawn(rev);
    this.log.appendLine(
      `commit log baseline (${why}): foreign revision drawn=${this.foreignWrites.lastDrawn}, ` +
      `latest revision=${rev.revision ?? 'none'}`,
    );
  }

  /** Emit the DAG refresh withheld while MATLAB owned the database. */
  flushDeferredDagRefresh(): void {
    if (!this.dagPanel) return;
    const deferred = this.dagPanel.matlabRuns.takeDeferredRefresh();
    if (deferred === 'none') return;
    if (deferred === 'send') {
      this.log.appendLine('MATLAB run finished — applying the deferred DAG refresh');
      this.dagPanel.postMessage({ method: 'dag_updated', params: { source: 'matlab_run_end' } });
    } else {
      this.log.appendLine('MATLAB run finished — the server\'s own refresh follows, sending no second one');
    }
    // The refresh draws MATLAB's revisions; the watcher's next change must
    // not redraw them again.
    void this.noteDrawnRevision('MATLAB run end');
  }

  private stopDbWatcher(): void {
    this.watcher?.dispose();
    this.watcher = undefined;
    if (this.watchDebounce) clearTimeout(this.watchDebounce);
    this.watchDebounce = undefined;
  }

  /**
   * Replace the server process, keeping the panels.
   *
   * Panels read `session.python` at call time rather than holding their own
   * reference, so nothing has to be "rebound" — the class of bug where a
   * plot tab kept writing to a destroyed stdin (ERR_STREAM_DESTROYED,
   * 2026-09-15) cannot arise.
   */
  adoptProcess(python: PythonProcess): void {
    this.python = python;
    // The old server's runs died with it and will never send run_done.
    this.dagPanel?.matlabRuns.clearPythonRuns();
    this.log.appendLine('server replaced — panels now talk to the new process');
  }

  /**
   * Stop this session's server and wait for it to let go of the database.
   *
   * A restart must do this BEFORE spawning the replacement. The server
   * drops the DuckDB file lock between requests, but it holds it for the
   * whole of `init_db` — so a new server started while the old one is
   * mid-request loses the race and dies on "Could not set lock on file".
   * `whenClosed` also gives the old process time to flush its last log
   * lines under its own prefix.
   */
  async stopProcess(): Promise<void> {
    this.python.kill();
    await this.python.whenClosed();
  }

  /** Close everything this session owns. Idempotent. */
  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;
    this.log.appendLine('session closing');
    this.stopDbWatcher();
    this.failureReporter?.dispose();
    // Plot tabs cannot outlive the server they issue plot_* RPCs to.
    this.closePlots();
    // `disposed` is already set, so the canvas's own dispose callback
    // re-entering here is a no-op.
    this.dagPanel?.dispose();
    this.python.kill();
    this.manager.forget(this);
  }

  private closePlots(): void {
    // Disposing a panel unregisters it, which mutates `plots`; sinks() is a
    // snapshot for exactly this reason.
    for (const panel of this.plots.sinks()) {
      (panel as PlotPanel).close();
    }
  }
}

/**
 * The open sessions, and everything that has to happen to start one.
 *
 * `SessionRegistry` (in `sessionCore.ts`) holds the pure bookkeeping —
 * identity, lookup, "which session does this command mean". This class adds
 * the parts that need `vscode`: the interpreter, the child process, the
 * readiness handshake and the failure report.
 */
export class SessionManager {
  private readonly registry = new SessionRegistry<Session>();

  /**
   * The database-less CSV server, kept OUT of the registry on purpose.
   *
   * The registry answers "which database does this command mean", and a
   * session with no database is never that answer — in it, a window with
   * only a CSV tab open would resolve "Plot Variable…" to the one server
   * structurally incapable of serving it.
   */
  private plotOnly: Session | undefined;
  private readonly changeHandlers: (() => void)[] = [];
  /** One version-mismatch warning per extension host, not one per session. */
  private versionWarned = false;
  /** The same, for a webview bundle from another release (`webviewBuild.ts`). */
  private webviewWarned = false;

  constructor(
    private readonly context: vscode.ExtensionContext,
    private readonly channel: vscode.OutputChannel,
  ) {}

  /** Called whenever the set of sessions, or the active one, changes. */
  onDidChange(handler: () => void): void {
    this.changeHandlers.push(handler);
  }

  private announceChange(): void {
    for (const handler of this.changeHandlers) handler();
  }

  get size(): number {
    return this.registry.size;
  }

  /** The open databases — what every command acts on. */
  all(): Session[] {
    return this.registry.all();
  }

  /**
   * Every live server, the database-less CSV one included. For diagnostics
   * and for anything that must not collide across processes (debugpy ports).
   */
  everything(): Session[] {
    return this.plotOnly ? [...this.registry.all(), this.plotOnly] : this.registry.all();
  }

  get active(): Session | undefined {
    return this.registry.active;
  }

  resolve(explicitId?: string): SessionResolution<Session> {
    return this.registry.resolve(explicitId);
  }

  /**
   * Resolve a session for a command, logging which rule decided.
   *
   * "The command went to the other database" and "the command did nothing"
   * are indistinguishable from the outside, so the rule is always recorded.
   */
  resolveForCommand(command: string, explicitId?: string): Session | undefined {
    const { session, source, detail } = this.registry.resolve(explicitId);
    this.channel.appendLine(`[session] ${command} → ${source}: ${detail}`);
    return session;
  }

  setActive(id: string): void {
    if (this.registry.active?.id === id) return;
    this.registry.setActive(id);
    this.channel.appendLine(`[session] active: ${this.registry.active?.label ?? '(none)'}`);
    this.announceChange();
  }

  /** Remove a disposed session. Called by `Session.dispose`, not directly. */
  forget(session: Session): void {
    if (this.plotOnly === session) this.plotOnly = undefined;
    this.registry.remove(session.id);
    this.channel.appendLine(
      `[session] closed ${session.label} — ${this.registry.size} still open`,
    );
    this.announceChange();
  }

  disposeAll(): void {
    for (const session of this.registry.all()) session.dispose();
    this.plotOnly?.dispose();
  }

  /**
   * Open a database, or reveal the session that already has it open.
   *
   * DuckDB is single-writer: a second server on the same file would lose the
   * lock race and report it as a mysterious `DatabaseLockedError`, so the
   * answer to "open this again" is "here it is".
   */
  async open(dbPath: string, schemaKeys?: SchemaDeclaration): Promise<Session | undefined> {
    const id = sessionIdForDb(dbPath);
    const existing = this.registry.get(id);
    if (existing) {
      this.channel.appendLine(
        `[session] ${existing.label} is already open — revealing its tab`,
      );
      existing.dagPanel?.reveal();
      this.setActive(existing.id);
      return existing;
    }

    const label = sessionLabel(dbPath);
    const log = prefixedLog(this.channel, label);
    const folders = (vscode.workspace.workspaceFolders ?? []).map((f) => f.uri.fsPath);
    const projectRoot = projectRootForDb(dbPath, folders);
    this.warnIfNoProjectRoot(projectRoot, label);

    const debugPort = this.allocateDebugPort();
    const args = buildServerArgs({ dbPath, schemaKeys, projectRoot });
    const python = await this.spawnReady(args, {
      log,
      label,
      cwd: projectRoot,
      debugPort,
      describe: [
        `  DB: ${dbPath}`,
        `  Project root: ${projectRoot ?? '(none — server will fall back, see above)'}`,
        ...(schemaKeys ? [`  Schema keys: [${declarationText(schemaKeys)}] (new DB)`] : []),
      ],
    });
    if (!python) return undefined;

    const session = Session.adopt({
      manager: this,
      id,
      dbPath,
      label,
      projectRoot,
      log,
      debugPort,
      python,
    });
    this.registry.add(session);

    session.dagPanel = new DagPanel(this.context, session, log);
    session.dagPanel.onDidDispose(() => session.dispose());
    session.dagPanel.onDidChangeActive((active) => {
      if (active) this.setActive(session.id);
    });
    // The terminal and clipboard MATLAB tiers finish inside DagPanel and
    // never emit a Python notification, so the flush is registered here
    // rather than off a run_done.
    session.dagPanel.matlabRuns.onAllFinished(() => session.flushDeferredDagRefresh());

    python.onNotification((method, params) => session.route(method, params));
    session.startDbWatcher();

    this.channel.appendLine(
      `[session] opened ${label} (id=${id}, ${this.registry.size} open)`,
    );
    this.announceChange();
    return session;
  }

  /**
   * The database-less session that serves CSV plot tabs.
   *
   * At most one, shared by every CSV tab and started on first use: a CSV
   * plot needs no project and no DuckDB (`plot_service` threads `csv_path`
   * through and every entry point is `db_connection(..., needed=not
   * csv_path)`), so there is nothing to keep separate between two of them.
   */
  async openPlotOnly(): Promise<Session | undefined> {
    if (this.plotOnly) return this.plotOnly;

    const log = prefixedLog(this.channel, PLOT_ONLY_LABEL);
    const debugPort = this.allocateDebugPort();
    const python = await this.spawnReady(
      buildPlotOnlyServerArgs({ logFile: this.plotOnlyLogFile() }),
      {
        log,
        label: PLOT_ONLY_LABEL,
        debugPort,
        describe: ['  No database — CSV plotting only'],
      },
    );
    if (!python) return undefined;

    const session = Session.adopt({
      manager: this,
      id: PLOT_ONLY_LABEL,
      dbPath: '',
      label: PLOT_ONLY_LABEL,
      projectRoot: undefined,
      log,
      debugPort,
      python,
    });
    this.plotOnly = session;
    python.onNotification((method, params) => session.route(method, params));
    this.channel.appendLine('[session] opened the plot-only server (no database)');
    this.announceChange();
    return session;
  }

  /**
   * Where a plot-only server writes its log.
   *
   * It has no database, so `scistack.log`'s "beside the .duckdb" convention has
   * no anchor, and dropping a log into whichever folder the user's CSV
   * happens to live in would scatter logs through their data. The
   * extension's own storage is the one place that is neither.
   */
  private plotOnlyLogFile(): string | undefined {
    const dir = this.context.logUri?.fsPath ?? this.context.globalStorageUri?.fsPath;
    return dir ? path.join(dir, 'scistack-plot-session.log') : undefined;
  }

  /** Restart a session's server in place, keeping its panels and tabs. */
  async restart(session: Session): Promise<boolean> {
    // Stop first, then spawn — see `stopProcess`. The old server must have
    // released the DuckDB file before the new one tries to open it.
    //
    // The cost of getting this wrong is asymmetric: a failed restart leaves
    // the session with a dead process and the panels reporting "the Python
    // server is not running" on every RPC, which reads like a crash.
    await session.stopProcess();

    if (session.isPlotOnly) {
      const python = await this.spawnReady(
        buildPlotOnlyServerArgs({ logFile: this.plotOnlyLogFile() }),
        { log: session.log, label: session.label, debugPort: session.debugPort, describe: [] },
      );
      if (!python) return this.reportDeadAfterRestart(session);
      session.adoptProcess(python);
      python.onNotification((method, params) => session.route(method, params));
      return true;
    }

    const args = buildServerArgs({
      dbPath: session.dbPath,
      projectRoot: session.projectRoot,
    });
    const python = await this.spawnReady(args, {
      log: session.log,
      label: session.label,
      cwd: session.projectRoot,
      debugPort: session.debugPort,
      describe: [`  DB: ${session.dbPath}`],
    });
    if (!python) return this.reportDeadAfterRestart(session);

    session.adoptProcess(python);
    python.onNotification((method, params) => session.route(method, params));
    session.dagPanel?.reveal();
    // Re-fetch the registry (and DAG) so anything added since the last start
    // is reflected, and the header re-reads which database this is.
    session.dagPanel?.postMessage({ method: 'dag_updated', params: { source: 'server_restart' } });
    session.dagPanel?.postMessage({ method: 'db_changed', params: {} });
    return true;
  }

  /**
   * The replacement server never started, and the old one is already
   * stopped. Say so: every later RPC from the still-open panels will fail,
   * and without this line that reads like a crash rather than a restart
   * that did not come back.
   */
  private reportDeadAfterRestart(session: Session): false {
    const message =
      `SciStack: ${session.label} has no server after the restart. ` +
      `Close its tab and open the database again.`;
    session.log.appendLine(message);
    vscode.window.showErrorMessage(message);
    return false;
  }

  /**
   * Spawn a server and wait for its `ready`, or report why it never came.
   *
   * Returns undefined on failure, having already told the user; the caller
   * simply does not create a session.
   */
  private async spawnReady(
    args: string[],
    opts: {
      log: LogSink;
      label: string;
      cwd?: string;
      debugPort?: number;
      describe: string[];
    },
  ): Promise<PythonProcess | undefined> {
    const interpreter = await resolvePythonPath();
    if (!interpreter) {
      vscode.window.showErrorMessage(
        'SciStack: Could not find a Python interpreter. ' +
        'Install the Python extension or set scistack.pythonPath in settings.'
      );
      return undefined;
    }
    const { path: pythonPath, source: interpreterSource } = interpreter;

    opts.log.appendLine('Starting SciStack server...');
    opts.log.appendLine(`  Python: ${pythonPath} (from ${interpreterSource})`);
    for (const line of opts.describe) opts.log.appendLine(line);

    const python = new PythonProcess(pythonPath, args, opts.log, {
      cwd: opts.cwd,
      debugPort: opts.debugPort,
    });

    const started = Date.now();
    const elapsed = () => `${((Date.now() - started) / 1000).toFixed(1)}s`;
    let cancelled = false;
    try {
      const timeout = vscode.workspace
        .getConfiguration('scistack')
        .get<number>('startupTimeoutMs', 60000);
      const ready = await this.withStartupStatus(python, opts.label, () => {
        cancelled = true;
        opts.log.appendLine(`Startup cancelled by user after ${elapsed()}`);
        python.kill();
      }, () => python.waitForReady(timeout));
      opts.log.appendLine(
        `Server ready in ${elapsed()} — DB: ${ready.db_name}, ` +
        `schema: [${(ready.schema_keys ?? []).join(', ')}]`,
      );
      this.reportVersionMismatch(opts.log, ready.version);
      return python;
    } catch (err) {
      python.kill();
      if (cancelled) return undefined;
      opts.log.appendLine(`Server failed to start after ${elapsed()}`);
      await reportStartupFailure(opts.log, this.channel, python, interpreterSource, err);
      return undefined;
    }
  }

  /**
   * Show a bottom-right "SciStack: starting <label>" notification while
   * `wait` runs, carrying the server's latest `progress` line and the
   * elapsed time (`startupStatus.ts` owns the text). It closes by itself
   * when `wait` settles, before any failure report is shown. Cancelling it
   * calls `onCancel`, which stops the server.
   */
  private withStartupStatus<T>(
    python: PythonProcess,
    label: string,
    onCancel: () => void,
    wait: () => Promise<T>,
  ): Thenable<T> {
    return vscode.window.withProgress(
      {
        location: vscode.ProgressLocation.Notification,
        title: `SciStack: starting ${label}`,
        cancellable: true,
      },
      async (progress, token) => {
        const started = Date.now();
        let last: string | undefined;
        let done = false;
        const show = () => {
          if (!done) progress.report({ message: startupStatusMessage(last, Date.now() - started) });
        };
        python.onProgress((message) => { last = message; show(); });
        token.onCancellationRequested(onCancel);
        show();
        // Tick the elapsed time so a slow step (one big import) still looks alive.
        const ticker = setInterval(show, 1000);
        try {
          return await wait();
        } finally {
          done = true;
          clearInterval(ticker);
        }
      },
    );
  }

  /**
   * Log both versions, and warn (once per extension host) when the installed
   * scistack-gui package is from a different release than this extension.
   */
  private reportVersionMismatch(log: LogSink, serverVersion: string | null | undefined): void {
    const extensionVersion: string = this.context.extension.packageJSON.version;
    const verdict = checkServerVersion(extensionVersion, serverVersion);
    log.appendLine(
      `  Versions: extension ${extensionVersion}, scistack-gui ${serverVersion ?? '(not reported)'}` +
        ` — ${verdict.kind}${verdict.kind === 'skipped' ? ` (${verdict.reason})` : ''}`,
    );
    if (verdict.kind === 'mismatch' && !this.versionWarned) {
      this.versionWarned = true;
      vscode.window.showWarningMessage(verdict.message);
    }
  }

  /** The extension that is running — what loaded every panel's bundle. */
  extensionIdentity(): ExtensionIdentity {
    return {
      version: this.context.extension.packageJSON.version,
      path: this.context.extensionPath,
      mode: vscode.ExtensionMode[this.context.extensionMode] ?? String(this.context.extensionMode),
    };
  }

  /**
   * Warn about a stale webview bundle once per extension host: every panel
   * of every session loads the same `dist/webview/`, so one warning says it.
   */
  warnStaleWebviewOnce(message: string): void {
    if (this.webviewWarned) return;
    this.webviewWarned = true;
    vscode.window.showWarningMessage(message);
  }

  /**
   * A debugpy port no other session is using.
   *
   * `debugpy.listen` on a port another server already holds fails, and the
   * server treats that as a warning — so with one fixed port the second
   * session silently has no debugger at all.
   */
  private allocateDebugPort(): number | undefined {
    const cfg = vscode.workspace.getConfiguration('scistack');
    if (!cfg.get<boolean>('debug', false)) return undefined;
    const base = cfg.get<number>('debugPort', 5678);
    const taken = new Set(this.everything().map((s) => s.debugPort));
    for (let offset = 0; offset < 64; offset++) {
      if (!taken.has(base + offset)) return base + offset;
    }
    return undefined;
  }

  /**
   * Warn when a database has no project folder to discover code from.
   *
   * With no `--project-root` the server falls back to the extension host's
   * working directory (`config.resolve_project_root` rule 3), which is
   * almost never where the user's code lives — so discovery comes back
   * empty and the canvas is unexplainedly bare.
   */
  private warnIfNoProjectRoot(projectRoot: string | undefined, label: string): void {
    if (projectRoot) return;
    const message =
      `SciStack: no folder is open in this window, so there is no project to ` +
      `discover pipeline code from for ${label}. Open your project folder and ` +
      `run "SciStack: Open Pipeline" again, or add paths from the Paths popup.`;
    this.channel.appendLine(message);
    if (warnedNoWorkspaceFolder) return;
    warnedNoWorkspaceFolder = true;
    vscode.window.showWarningMessage(message);
  }
}

// The "no workspace folder open" warning is shown once per session of VS
// Code: it is advice about how the window is set up, not about this
// particular start, and "Restart Python Process" is hit repeatedly while
// iterating on code.
let warnedNoWorkspaceFolder = false;

interface ResolvedInterpreter {
  path: string;
  /** Human-readable origin, so an error message can say where to change it. */
  source: string;
}

export async function resolvePythonPath(): Promise<ResolvedInterpreter | undefined> {
  // 1. Check extension setting
  const config = vscode.workspace.getConfiguration('scistack');
  const configured = config.get<string>('pythonPath');
  if (configured) return { path: configured, source: 'scistack.pythonPath setting' };

  // 2. Try the VS Code Python extension
  const pythonExt = vscode.extensions.getExtension('ms-python.python');
  if (pythonExt) {
    if (!pythonExt.isActive) await pythonExt.activate();
    const api = pythonExt.exports;
    if (api?.environments?.getActiveEnvironmentPath) {
      const envPath = api.environments.getActiveEnvironmentPath();
      if (envPath?.path) {
        return { path: envPath.path, source: 'active interpreter from the Python extension' };
      }
    }
  }

  // 3. Fallback to "python3" on PATH
  return { path: 'python3', source: 'PATH fallback (no Python extension interpreter)' };
}

/**
 * Explain a failed server start.
 *
 * The bare rejection reason ("Python process exited (code=1)") never says
 * which interpreter was used or what it was missing, which is the whole
 * question when scistack_gui simply is not installed in the environment
 * VS Code picked. So: probe the interpreter, classify, and offer the fix.
 */
async function reportStartupFailure(
  log: LogSink,
  channel: vscode.OutputChannel,
  failed: PythonProcess,
  interpreterSource: string,
  err: unknown,
): Promise<void> {
  const errorMessage = err instanceof Error ? err.message : String(err);
  log.appendLine(`Server failed to start: ${errorMessage}`);
  log.appendLine(`Probing interpreter ${failed.pythonPath}...`);

  // Let the dying child flush its stderr before we quote it.
  await failed.whenClosed();
  const probe = await probeInterpreter(failed.pythonPath);
  const diagnosis = diagnoseStartupFailure({
    pythonPath: failed.pythonPath,
    interpreterSource,
    args: failed.args,
    errorMessage,
    stderr: failed.getStderr(),
    exitCode: failed.getExitCode(),
    probe,
  });

  log.appendLine('');
  log.appendLine(`=== SciStack startup failure (${diagnosis.kind}) ===`);
  log.appendLine(diagnosis.detail);
  if (diagnosis.installCommand) {
    log.appendLine(`Install with: ${diagnosis.installCommand}`);
  }
  log.appendLine('=== end of startup failure report ===');

  await showDiagnosisMessage(diagnosis, channel);
}

const ACTION_LABELS: Record<StartupAction, string> = {
  showOutput: 'Show Details',
  selectInterpreter: 'Select Interpreter',
  openSettings: 'Open Settings',
  copyInstallCommand: 'Copy Install Command',
};

async function showDiagnosisMessage(
  diagnosis: StartupDiagnosis,
  channel: vscode.OutputChannel,
): Promise<void> {
  const labels = diagnosis.actions.map((a) => ACTION_LABELS[a]);
  const picked = await vscode.window.showErrorMessage(diagnosis.message, ...labels);
  if (!picked) return;

  const action = diagnosis.actions.find((a) => ACTION_LABELS[a] === picked);
  switch (action) {
    case 'showOutput':
      channel.show(true);
      break;
    case 'selectInterpreter':
      await vscode.commands.executeCommand('python.setInterpreter');
      break;
    case 'openSettings':
      await vscode.commands.executeCommand(
        'workbench.action.openSettings', 'scistack.pythonPath'
      );
      break;
    case 'copyInstallCommand':
      if (diagnosis.installCommand) {
        await vscode.env.clipboard.writeText(diagnosis.installCommand);
        vscode.window.showInformationMessage(
          `SciStack: copied to clipboard — ${diagnosis.installCommand}`
        );
      }
      break;
  }
}
