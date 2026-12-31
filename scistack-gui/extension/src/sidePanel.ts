/**
 * The Activity Bar "SciStack" view: a webview with four tabs (Pipelines,
 * Runs, Data, Steps) over the ACTIVE session, the database whose canvas was focused last
 * (docs/claude/left-panel.md). The React side is
 * frontend/src/sidePanel/SidePanel.tsx, loaded from the SAME bundle as the
 * canvas and switched by `window.__SCISTACK_VIEW__ = {view: 'side'}`.
 *
 * It replaced the native tree view (GitHub #28), which became the Steps tab:
 * a tree view cannot show tabs, coloured cards or a sort menu.
 *
 * What this host does, and nothing else:
 * - keeps each session's latest ROOT graph, relayed by dagPanel.ts from the
 *   canvas's own `get_pipeline` replies (no endpoint of its own; the Steps tab
 *   and the Data tab's out-of-date colours read the canvas's verdicts);
 * - pushes `side_state` ({session, graph}) when the active session or its
 *   graph changes;
 * - answers `side_get_state`, `side_reveal_step`, `side_open_run_report`,
 *   `side_show_pipeline` and `side_open_pipeline`;
 * - passes on the server's notices that the list of pipelines changed;
 * - forwards every other method to the active session's server.
 */

import * as path from 'path';
import * as vscode from 'vscode';
import type { SessionManager } from './session';
import { webviewCsp } from './webviewCsp';

/** The view id in package.json. */
export const SIDE_VIEW_ID = 'scistackPipeline';

/** The root graph of each open session, as the canvas last fetched it. */
const graphs = new Map<string, unknown>();
let provider: SidePanelProvider | undefined;

/**
 * dagPanel.ts calls this with every root `get_pipeline` reply. Kept at module
 * level so a canvas can relay before the view was ever opened: the panel
 * reads the stored graph when it first resolves.
 */
export function relayGraph(sessionId: string, graph: unknown): void {
  graphs.set(sessionId, graph);
  provider?.graphChanged(sessionId);
}

/** The server notices the Pipelines tab reads its list again on. */
const LIST_NOTICES = new Set(['pipelines_changed', 'dag_updated']);

/** session.ts calls this with every server notice of a session. */
export function relayNotice(sessionId: string, method: string, params: Record<string, unknown>): void {
  if (LIST_NOTICES.has(method)) provider?.notice(sessionId, method, params);
}

export class SidePanelProvider implements vscode.WebviewViewProvider {
  private view: vscode.WebviewView | undefined;

  constructor(
    private readonly context: vscode.ExtensionContext,
    private readonly sessions: SessionManager,
    private readonly channel: vscode.OutputChannel,
  ) {
    provider = this;
    sessions.onDidChange(() => {
      const open = new Set(sessions.all().map(s => s.id));
      for (const id of [...graphs.keys()]) if (!open.has(id)) graphs.delete(id);
      this.pushState('sessions changed');
    });
  }

  resolveWebviewView(view: vscode.WebviewView): void {
    this.view = view;
    const webviewDir = path.join(this.context.extensionPath, 'dist', 'webview');
    view.webview.options = {
      enableScripts: true,
      localResourceRoots: [vscode.Uri.file(webviewDir)],
    };
    view.webview.html = this.html(view.webview, webviewDir);
    view.webview.onDidReceiveMessage((msg: Record<string, unknown>) => this.onMessage(msg));
    view.onDidDispose(() => {
      this.view = undefined;
    });
    this.channel.appendLine('[side] view resolved');
  }

  graphChanged(sessionId: string): void {
    if (this.sessions.active?.id === sessionId) this.pushState('graph relayed');
  }

  notice(sessionId: string, method: string, params: Record<string, unknown>): void {
    if (this.sessions.active?.id === sessionId) void this.view?.webview.postMessage({ method, params });
  }

  private state(): Record<string, unknown> {
    const s = this.sessions.active;
    return {
      session: s ? { id: s.id, label: s.label } : null,
      graph: s ? graphs.get(s.id) ?? null : null,
    };
  }

  private pushState(why: string): void {
    if (!this.view) return;
    const s = this.sessions.active;
    this.channel.appendLine(
      `[side] state → ${s?.label ?? '(no session)'} (${why}; graph ${s && graphs.has(s.id) ? 'yes' : 'no'})`,
    );
    void this.view.webview.postMessage({ method: 'side_state', params: this.state() });
  }

  private reply(id: unknown, body: { result?: unknown; error?: { message: string } }): void {
    void this.view?.webview.postMessage({ id, ...body });
  }

  private async onMessage(msg: Record<string, unknown>): Promise<void> {
    const method = String(msg.method ?? '');
    const params = (msg.params ?? {}) as Record<string, unknown>;

    if (method === 'side_get_state') {
      this.reply(msg.id, { result: this.state() });
      return;
    }
    if (method === 'side_open_pipeline') {
      await vscode.commands.executeCommand('scistack.openPipeline');
      this.reply(msg.id, { result: { ok: true } });
      return;
    }
    if (method === 'side_reveal_step') {
      await vscode.commands.executeCommand(
        'scistack.revealStep',
        this.sessions.active?.id,
        params.node_id ?? undefined,
        params.variables ?? [],
        params.states ?? [],
      );
      this.reply(msg.id, { result: { ok: true } });
      return;
    }

    if (method === 'side_show_pipeline') {
      // Which canvas shows is the canvas's own state (ScopeContext).
      const session = this.sessions.active;
      if (!session?.dagPanel) {
        this.channel.appendLine(`[side] open pipeline ${String(params.name)}: no canvas open`);
        this.reply(msg.id, { error: { message: 'Open the pipeline canvas first.' } });
        return;
      }
      session.dagPanel.reveal();
      session.dagPanel.postMessage({ method: 'show_pipeline', params });
      this.channel.appendLine(`[side] open pipeline ${String(params.name)} → canvas`);
      this.reply(msg.id, { result: { ok: true } });
      return;
    }

    if (method === 'side_open_run_report') {
      // The step view lives on the canvas (StepViewContext).
      const session = this.sessions.active;
      if (!session?.dagPanel) {
        this.channel.appendLine(`[side] open run report ${String(params.runId)}: no canvas open`);
        this.reply(msg.id, { error: { message: 'Open the pipeline canvas to see a run report.' } });
        return;
      }
      session.dagPanel.reveal();
      session.dagPanel.postMessage({
        method: 'open_run_report',
        params: { functionName: params.functionName, runId: params.runId },
      });
      this.channel.appendLine(`[side] open run report ${String(params.runId)} (${String(params.functionName)}) → canvas`);
      this.reply(msg.id, { result: { ok: true } });
      return;
    }

    const session = this.sessions.active;
    if (!session) {
      this.reply(msg.id, { error: { message: 'No pipeline is open.' } });
      return;
    }
    const forwarded =
      method === 'report_client_build' ? session.reportWebviewBuild(params) : params;
    const t0 = Date.now();
    try {
      const result = await session.python.request(method, forwarded);
      if (method.startsWith('list_')) {
        this.channel.appendLine(`[side] ${method} → ${session.label} in ${Date.now() - t0} ms`);
      }
      this.reply(msg.id, { result });
    } catch (err) {
      this.channel.appendLine(`[side] ${method} failed for ${session.label}: ${err}`);
      this.reply(msg.id, { error: { message: String(err) } });
    }
  }

  private html(webview: vscode.Webview, webviewDir: string): string {
    const scriptUri = webview.asWebviewUri(vscode.Uri.file(path.join(webviewDir, 'index.js')));
    const styleUri = webview.asWebviewUri(vscode.Uri.file(path.join(webviewDir, 'index.css')));
    const nonce = getNonce();
    return `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <meta http-equiv="Content-Security-Policy" content="${webviewCsp(webview.cspSource, nonce)}" />
  <link rel="stylesheet" href="${styleUri}" />
  <title>SciStack</title>
  <style>
    html, body, #root { margin: 0; padding: 0; width: 100%; height: 100%; overflow: hidden; }
    body { background: var(--vscode-sideBar-background); }
  </style>
</head>
<body>
  <div id="root"></div>
  <script nonce="${nonce}">window.__SCISTACK_VIEW__ = {"view": "side"};</script>
  <script nonce="${nonce}" src="${scriptUri}"></script>
</body>
</html>`;
  }
}

function getNonce(): string {
  const chars = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789';
  let text = '';
  for (let i = 0; i < 32; i++) text += chars.charAt(Math.floor(Math.random() * chars.length));
  return text;
}
