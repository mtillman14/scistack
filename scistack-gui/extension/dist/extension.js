"use strict";
var __create = Object.create;
var __defProp = Object.defineProperty;
var __getOwnPropDesc = Object.getOwnPropertyDescriptor;
var __getOwnPropNames = Object.getOwnPropertyNames;
var __getProtoOf = Object.getPrototypeOf;
var __hasOwnProp = Object.prototype.hasOwnProperty;
var __export = (target, all) => {
  for (var name in all)
    __defProp(target, name, { get: all[name], enumerable: true });
};
var __copyProps = (to, from, except, desc) => {
  if (from && typeof from === "object" || typeof from === "function") {
    for (let key of __getOwnPropNames(from))
      if (!__hasOwnProp.call(to, key) && key !== except)
        __defProp(to, key, { get: () => from[key], enumerable: !(desc = __getOwnPropDesc(from, key)) || desc.enumerable });
  }
  return to;
};
var __toESM = (mod, isNodeMode, target) => (target = mod != null ? __create(__getProtoOf(mod)) : {}, __copyProps(
  // If the importer is in node compatibility mode or this is not an ESM
  // file that has been converted to a CommonJS file using a Babel-
  // compatible transform (i.e. "__esModule" has not been set), then set
  // "default" to the CommonJS "module.exports" for node compatibility.
  isNodeMode || !mod || !mod.__esModule ? __defProp(target, "default", { value: mod, enumerable: true }) : target,
  mod
));
var __toCommonJS = (mod) => __copyProps(__defProp({}, "__esModule", { value: true }), mod);

// src/extension.ts
var extension_exports = {};
__export(extension_exports, {
  activate: () => activate,
  deactivate: () => deactivate
});
module.exports = __toCommonJS(extension_exports);
var path9 = __toESM(require("path"));
var vscode10 = __toESM(require("vscode"));

// src/bundleImport.ts
var path7 = __toESM(require("path"));
var import_child_process3 = require("child_process");
var vscode8 = __toESM(require("vscode"));

// src/schemaKeysText.ts
function parseSchemaText(text2) {
  const trimmed = text2.trim();
  if (!trimmed)
    return { branches: [], error: "Provide at least one schema key" };
  const branches = trimmed.split(";").map(
    (part) => part.split(",").map((k) => k.trim()).filter(Boolean)
  );
  const parent = /* @__PURE__ */ new Map();
  for (const branch of branches) {
    if (branch.length === 0)
      return { branches, error: "A schema key branch cannot be empty." };
    const seen = /* @__PURE__ */ new Set();
    let previous = null;
    for (const key of branch) {
      if (seen.has(key)) {
        return { branches, error: `Schema key '${key}' is repeated within the branch ${branch.join(", ")}.` };
      }
      seen.add(key);
      if (parent.has(key) && parent.get(key) !== previous) {
        return {
          branches,
          error: `Schema key '${key}' has two different parents: '${parent.get(key)}' and '${previous}'. A key sits under one parent.`
        };
      }
      if (!parent.has(key))
        parent.set(key, previous);
      previous = key;
    }
  }
  return { branches, error: null };
}
function formatSchemaText(branches) {
  return branches.map((b) => b.join(", ")).join("; ");
}
function flatKeys(branches) {
  const out = [];
  for (const b of branches)
    for (const k of b)
      if (!out.includes(k))
        out.push(k);
  return out;
}
function schemaArg(branches) {
  return branches.map((b) => b.join(",")).join(";");
}
function describeSchema(branches) {
  if (branches.length === 1)
    return `${branches[0].length} key(s): ${branches[0].join(" \u2192 ")}`;
  return `${branches.length} branches: ` + branches.map((b) => b.join(" \u2192 ")).join("  |  ");
}
function declarationOf(branches) {
  return branches.length === 1 ? branches[0] : branches;
}
function declarationArg(d) {
  return isBranched(d) ? schemaArg(d) : d.join(",");
}
function declarationText(d) {
  return isBranched(d) ? formatSchemaText(d) : d.join(", ");
}
function isBranched(d) {
  return d.length > 0 && Array.isArray(d[0]);
}

// src/bundleImportCore.ts
function isBranched2(schema) {
  return schema.length > 0 && Array.isArray(schema[0]);
}
function dataFolderHint(root) {
  const parts = [`Used by ${root.path_inputs.join(", ")}; the files are not in the bundle.`];
  if (root.was)
    parts.push(`The exporter's folder: ${root.was}.`);
  if (root.here)
    parts.push(`Already set here: ${root.here}.`);
  return parts.join(" ");
}
var BUNDLE_CLI_MODULE = "scistack_gui.bundle_cli";
var PROJECT_BUNDLE_EXTENSION = ".sciproject";
function buildInfoArgs(bundle) {
  return ["-m", BUNDLE_CLI_MODULE, "bundle-info", bundle, "--json"];
}
function buildImportArgs(c) {
  const args = ["-m", BUNDLE_CLI_MODULE, "import", c.bundle, "--into", c.into, "--json"];
  if (c.schema && c.schema.length > 0) {
    if (isBranched2(c.schema))
      args.push("--schema", schemaArg(c.schema));
    else
      args.push("--schema", ...c.schema);
  }
  for (const [from, to] of Object.entries(c.keyMap ?? {})) {
    args.push("--map", `${from}=${to ?? ""}`);
  }
  for (const [name, folder] of Object.entries(c.pathRoots ?? {})) {
    args.push("--path-root", `${name}=${folder}`);
  }
  args.push(c.importHistory ? "--history" : "--no-history");
  if (c.valueRules !== void 0)
    args.push(c.valueRules ? "--value-rules" : "--no-value-rules");
  return args;
}
function parseCliJson(stdout) {
  const lines = stdout.split(/\r?\n/).map((l) => l.trim()).filter(Boolean);
  for (let i = lines.length - 1; i >= 0; i--) {
    if (!lines[i].startsWith("{"))
      continue;
    try {
      return JSON.parse(lines[i]);
    } catch {
      break;
    }
  }
  return { ok: false, error: `no JSON answer from ${BUNDLE_CLI_MODULE}; output was:
${stdout.slice(-2e3)}` };
}
function asksAboutValueRules(info, importHistory, schema) {
  if (!importHistory || !info.has_history)
    return false;
  if (schema.join("\0") !== info.schema_keys.join("\0"))
    return false;
  const rows = info.value_rule_rows;
  if (rows === void 0 || rows === null)
    return true;
  return Object.values(rows).some((n) => n > 0);
}
function keysNeedingAChoice(exporter, recipient) {
  return exporter.filter((k) => !recipient.includes(k));
}
function formatImportReport(r) {
  const out = [];
  out.push(`# Imported \`${r.package}\``, "");
  out.push(`- Project folder: \`${r.root}\``);
  out.push(`- Database: \`${r.db_path}\``);
  out.push(`- Schema: ${r.schema_keys.map((k) => `\`${k}\``).join(" \u2192 ")}`, "");
  const schema = r.sections.schema ?? {};
  const renamed = Object.entries(schema.key_map ?? {}).filter(([a, b]) => a !== b);
  if (renamed.length > 0) {
    out.push("## Schema keys", "");
    for (const [a, b] of renamed)
      out.push(`- \`${a}\` \u2192 ${b === null ? "_dropped_" : `\`${b}\``}`);
    out.push("");
  }
  if ((schema.dropped ?? []).length + (schema.flagged ?? []).length > 0) {
    out.push("## Review", "");
    for (const [where, key] of schema.dropped ?? []) {
      out.push(`- **dropped** ${where}: referred to \`${key}\`, which has no counterpart`);
    }
    for (const [where, why] of schema.flagged ?? [])
      out.push(`- ${where}: ${why}`);
    out.push("");
  }
  const env3 = r.sections.env;
  if (env3 && env3.install) {
    out.push("## Environment", "");
    if (env3.missing.length > 0)
      out.push(`- Missing: ${env3.missing.join(", ")}`);
    for (const d of env3.different)
      out.push(`- ${d.name}: exported ${d.exported}, here ${d.here}`);
    out.push("", "Install with:", "", "```", env3.install, "```", "");
  }
  const history = r.sections.history;
  if (history) {
    out.push("## History", "");
    if (history.live)
      out.push("- Loaded live, with its data.");
    else if (history.kept_at) {
      out.push(
        `- Run history kept as files in \`${history.kept_at}\` (not in the live database: its data was not in the bundle, or the schema changed). Kept for reproduction checks.`
      );
    } else
      out.push("- Not imported.");
    out.push("");
  }
  out.push("## Sections", "");
  for (const [name, section] of Object.entries(r.sections).sort()) {
    if (name === "schema" || name === "env")
      continue;
    const parts = Object.entries(section ?? {}).map(
      ([k, v]) => Array.isArray(v) || v && typeof v === "object" ? `${k}: ${Array.isArray(v) ? v.length : Object.keys(v).length}` : `${k}: ${String(v)}`
    );
    out.push(`- **${name}** ${parts.join(", ") || "_nothing to report_"}`);
  }
  out.push("");
  if (r.warnings.length > 0) {
    out.push("## Warnings", "");
    for (const w of r.warnings)
      out.push(`- ${w}`);
    out.push("");
  }
  out.push(`## Created (${r.created.length})`, "");
  for (const c of r.created)
    out.push(`- \`${c}\``);
  out.push("");
  return out.join("\n");
}
function buildInstallArgs(root) {
  return ["-m", BUNDLE_CLI_MODULE, "install", root, "--yes", "--json"];
}
function describeInstall(r) {
  if (r.status === "installed")
    return `installed ${r.installed.join(", ")}`;
  if (r.status === "nothing")
    return "nothing to install";
  const conflicts = r.conflicts.length ? ` Conflicts: ${r.conflicts.join("; ")}.` : "";
  const manual = r.command ? ` To install by hand: ${r.command}` : "";
  return `install ${r.status}: ${r.reason}.${conflicts}${manual}`;
}

// src/session.ts
var path6 = __toESM(require("path"));
var vscode7 = __toESM(require("vscode"));

// src/sidePanel.ts
var path = __toESM(require("path"));
var vscode = __toESM(require("vscode"));

// src/webviewCsp.ts
function webviewCspDirectives(cspSource, nonce) {
  return [
    ["default-src", "'none'"],
    ["style-src", `${cspSource} 'unsafe-inline'`],
    ["script-src", `'nonce-${nonce}'`],
    ["img-src", `${cspSource} data: blob:`],
    ["font-src", cspSource]
  ];
}
function webviewCsp(cspSource, nonce) {
  return webviewCspDirectives(cspSource, nonce).map(([name, sources]) => `${name} ${sources};`).join(" ");
}

// src/sidePanel.ts
var SIDE_VIEW_ID = "scistackPipeline";
var graphs = /* @__PURE__ */ new Map();
var provider;
function relayGraph(sessionId, graph) {
  graphs.set(sessionId, graph);
  provider?.graphChanged(sessionId);
}
var LIST_NOTICES = /* @__PURE__ */ new Set(["pipelines_changed", "dag_updated"]);
function relayNotice(sessionId, method, params) {
  if (LIST_NOTICES.has(method))
    provider?.notice(sessionId, method, params);
}
var SidePanelProvider = class {
  constructor(context, sessions2, channel) {
    this.context = context;
    this.sessions = sessions2;
    this.channel = channel;
    provider = this;
    sessions2.onDidChange(() => {
      const open = new Set(sessions2.all().map((s) => s.id));
      for (const id of [...graphs.keys()])
        if (!open.has(id))
          graphs.delete(id);
      this.pushState("sessions changed");
    });
  }
  resolveWebviewView(view) {
    this.view = view;
    const webviewDir = path.join(this.context.extensionPath, "dist", "webview");
    view.webview.options = {
      enableScripts: true,
      localResourceRoots: [vscode.Uri.file(webviewDir)]
    };
    view.webview.html = this.html(view.webview, webviewDir);
    view.webview.onDidReceiveMessage((msg) => this.onMessage(msg));
    view.onDidDispose(() => {
      this.view = void 0;
    });
    this.channel.appendLine("[side] view resolved");
  }
  graphChanged(sessionId) {
    if (this.sessions.active?.id === sessionId)
      this.pushState("graph relayed");
  }
  notice(sessionId, method, params) {
    if (this.sessions.active?.id === sessionId)
      void this.view?.webview.postMessage({ method, params });
  }
  state() {
    const s = this.sessions.active;
    return {
      session: s ? { id: s.id, label: s.label } : null,
      graph: s ? graphs.get(s.id) ?? null : null
    };
  }
  pushState(why) {
    if (!this.view)
      return;
    const s = this.sessions.active;
    this.channel.appendLine(
      `[side] state \u2192 ${s?.label ?? "(no session)"} (${why}; graph ${s && graphs.has(s.id) ? "yes" : "no"})`
    );
    void this.view.webview.postMessage({ method: "side_state", params: this.state() });
  }
  reply(id, body) {
    void this.view?.webview.postMessage({ id, ...body });
  }
  async onMessage(msg) {
    const method = String(msg.method ?? "");
    const params = msg.params ?? {};
    if (method === "side_get_state") {
      this.reply(msg.id, { result: this.state() });
      return;
    }
    if (method === "side_open_pipeline") {
      await vscode.commands.executeCommand("scistack.openPipeline");
      this.reply(msg.id, { result: { ok: true } });
      return;
    }
    if (method === "side_reveal_step") {
      await vscode.commands.executeCommand(
        "scistack.revealStep",
        this.sessions.active?.id,
        params.node_id ?? void 0,
        params.variables ?? [],
        params.states ?? []
      );
      this.reply(msg.id, { result: { ok: true } });
      return;
    }
    if (method === "side_show_pipeline") {
      const session2 = this.sessions.active;
      if (!session2?.dagPanel) {
        this.channel.appendLine(`[side] open pipeline ${String(params.name)}: no canvas open`);
        this.reply(msg.id, { error: { message: "Open the pipeline canvas first." } });
        return;
      }
      session2.dagPanel.reveal();
      session2.dagPanel.postMessage({ method: "show_pipeline", params });
      this.channel.appendLine(`[side] open pipeline ${String(params.name)} \u2192 canvas`);
      this.reply(msg.id, { result: { ok: true } });
      return;
    }
    if (method === "side_open_run_report") {
      const session2 = this.sessions.active;
      if (!session2?.dagPanel) {
        this.channel.appendLine(`[side] open run report ${String(params.runId)}: no canvas open`);
        this.reply(msg.id, { error: { message: "Open the pipeline canvas to see a run report." } });
        return;
      }
      session2.dagPanel.reveal();
      session2.dagPanel.postMessage({
        method: "open_run_report",
        params: { functionName: params.functionName, runId: params.runId }
      });
      this.channel.appendLine(`[side] open run report ${String(params.runId)} (${String(params.functionName)}) \u2192 canvas`);
      this.reply(msg.id, { result: { ok: true } });
      return;
    }
    const session = this.sessions.active;
    if (!session) {
      this.reply(msg.id, { error: { message: "No pipeline is open." } });
      return;
    }
    const forwarded = method === "report_client_build" ? session.reportWebviewBuild(params) : params;
    const t0 = Date.now();
    try {
      const result = await session.python.request(method, forwarded);
      if (method.startsWith("list_")) {
        this.channel.appendLine(`[side] ${method} \u2192 ${session.label} in ${Date.now() - t0} ms`);
      }
      this.reply(msg.id, { result });
    } catch (err) {
      this.channel.appendLine(`[side] ${method} failed for ${session.label}: ${err}`);
      this.reply(msg.id, { error: { message: String(err) } });
    }
  }
  html(webview, webviewDir) {
    const scriptUri = webview.asWebviewUri(vscode.Uri.file(path.join(webviewDir, "index.js")));
    const styleUri = webview.asWebviewUri(vscode.Uri.file(path.join(webviewDir, "index.css")));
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
};
function getNonce() {
  const chars = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
  let text2 = "";
  for (let i = 0; i < 32; i++)
    text2 += chars.charAt(Math.floor(Math.random() * chars.length));
  return text2;
}

// src/dagPanel.ts
var vscode4 = __toESM(require("vscode"));

// src/revealInEditor.ts
var vscode2 = __toESM(require("vscode"));
async function revealInEditor(params, log) {
  const { file, line } = params;
  log.appendLine(`reveal_in_editor: file=${file} line=${line}`);
  if (!file)
    return { ok: false, error: "No file path provided." };
  const uri = buildFileUri(file);
  log.appendLine(`reveal_in_editor: resolved uri=${uri.toString()}`);
  let doc;
  try {
    doc = await vscode2.workspace.openTextDocument(uri);
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    log.appendLine(
      `reveal_in_editor: openTextDocument failed for ${uri.toString()}: ${msg}`
    );
    return { ok: false, error: `openTextDocument failed: ${msg}` };
  }
  const zeroBased = Math.max(0, (line ?? 1) - 1);
  const selection = new vscode2.Range(zeroBased, 0, zeroBased, 0);
  let editor;
  try {
    editor = await vscode2.window.showTextDocument(doc, {
      viewColumn: vscode2.ViewColumn.Beside,
      preserveFocus: false,
      selection
    });
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    log.appendLine(
      `reveal_in_editor: showTextDocument failed for ${uri.toString()}: ${msg}`
    );
    return { ok: false, error: `showTextDocument failed: ${msg}` };
  }
  editor.revealRange(selection, vscode2.TextEditorRevealType.InCenter);
  return { ok: true };
}
function buildFileUri(file) {
  if (file.startsWith("\\\\") || file.startsWith("//")) {
    const rest = file.replace(/^[\\/]{2}/, "");
    const slashIdx = rest.search(/[\\/]/);
    if (slashIdx > 0) {
      const authority = rest.substring(0, slashIdx);
      const pathPart = "/" + rest.substring(slashIdx + 1).replace(/\\/g, "/");
      return vscode2.Uri.from({ scheme: "file", authority, path: pathPart });
    }
  }
  return vscode2.Uri.file(file);
}

// src/dagPanel.ts
var path4 = __toESM(require("path"));

// src/panelRegistry.ts
var PanelRegistry = class {
  constructor() {
    this.panels = /* @__PURE__ */ new Set();
  }
  /** Number of panels currently registered. */
  get size() {
    return this.panels.size;
  }
  /**
   * The registered panels, for a caller that must act on each one (closing
   * a session's plot tabs). A snapshot, because disposing a panel
   * unregisters it and would otherwise mutate the set mid-iteration.
   */
  sinks() {
    return [...this.panels];
  }
  /**
   * Register a panel. Returns the function that removes it again — call it
   * from the panel's dispose, or a closed tab keeps receiving messages.
   */
  add(sink) {
    this.panels.add(sink);
    return () => {
      this.panels.delete(sink);
    };
  }
  /**
   * Post to every registered panel. Returns how many received it, which is
   * what the caller logs — "emitted, 0 panels" is the signature of this bug
   * and is otherwise indistinguishable from a message that was never sent.
   *
   * One panel that throws (a webview disposed between the notification and
   * this loop) must not swallow delivery to the rest, so failures are counted
   * out rather than propagated.
   */
  send(msg) {
    let delivered = 0;
    for (const sink of this.panels) {
      try {
        sink.postMessage(msg);
        delivered += 1;
      } catch {
      }
    }
    return delivered;
  }
};

// src/plotTheme.ts
var PLOT_THEME_STATE_KEY = "scistack.plotTheme";
var DEFAULT_PLOT_THEME = "dark";
function parsePlotThemeMode(value) {
  return value === "dark" || value === "light" ? value : null;
}
var PlotThemeHost = class {
  constructor(memento) {
    this.memento = memento;
    this.sinks = new PanelRegistry();
  }
  /** The stored mode; anything unreadable is the default, not an error. */
  get mode() {
    return parsePlotThemeMode(this.memento.get(PLOT_THEME_STATE_KEY)) ?? DEFAULT_PLOT_THEME;
  }
  /** Register a webview for changes. Call the returned function on dispose. */
  add(sink) {
    return this.sinks.add(sink);
  }
  /**
   * Store `value` and tell every open webview but `origin` (which switched
   * itself already). Returns how many were told, for the caller's log line.
   * Throws on anything that is not a mode, so a malformed request is answered
   * with an error instead of storing garbage.
   */
  async set(value, origin) {
    const mode = parsePlotThemeMode(value);
    if (!mode)
      throw new Error(`not a plot theme: ${JSON.stringify(value)}`);
    await this.memento.update(PLOT_THEME_STATE_KEY, mode);
    const msg = { method: "plot_theme_changed", params: { mode } };
    let notified = 0;
    for (const sink of this.sinks.sinks()) {
      if (sink === origin)
        continue;
      try {
        sink.postMessage(msg);
        notified += 1;
      } catch {
      }
    }
    return { mode, notified };
  }
  /**
   * The `<script>` body that hands a new webview the current mode. JSON, so
   * the value cannot break out of the tag whatever the store holds.
   */
  initScript() {
    return `window.__SCISTACK_PLOT_THEME__ = ${JSON.stringify(this.mode)};`;
  }
};
var shared;
function plotThemeHost(memento) {
  shared ??= new PlotThemeHost(memento);
  return shared;
}
async function answerSetPlotTheme(host, msg, panel, log) {
  try {
    const params = msg.params ?? {};
    const { mode, notified } = await host.set(params.mode, panel);
    log.appendLine(`plot theme: ${mode} (stored; ${notified} other webview(s) told)`);
    panel.postMessage({ id: msg.id, result: { mode } });
  } catch (err) {
    log.appendLine(`plot theme: set failed \u2014 ${err}`);
    panel.postMessage({ id: msg.id, error: { message: String(err) } });
  }
}

// src/openExternal.ts
function isAllowedExternalUrl(raw) {
  if (typeof raw !== "string")
    return false;
  let url;
  try {
    url = new URL(raw);
  } catch {
    return false;
  }
  return url.protocol === "https:" && url.hostname === "github.com" && url.username === "" && url.password === "";
}

// src/sessionCore.ts
var path2 = __toESM(require("path"));
function prefixedLog(sink, prefix) {
  return {
    appendLine(line) {
      for (const one of line.split("\n")) {
        sink.appendLine(`[${prefix}] ${one}`);
      }
    }
  };
}
function sessionIdForDb(dbPath, platform = process.platform) {
  const resolved = path2.resolve(dbPath);
  return platform === "win32" ? resolved.toLowerCase() : resolved;
}
function sessionLabel(dbPath) {
  return path2.basename(dbPath);
}
function sessionSlug(id) {
  let hash = 2166136261;
  for (let i = 0; i < id.length; i++) {
    hash ^= id.charCodeAt(i);
    hash = Math.imul(hash, 16777619) >>> 0;
  }
  return hash.toString(16).padStart(8, "0");
}
function projectRootForDb(dbPath, folders, platform = process.platform) {
  if (folders.length === 0)
    return void 0;
  const db = sessionIdForDb(dbPath, platform);
  let best;
  for (const folder of folders) {
    const root = sessionIdForDb(folder, platform);
    const prefix = root.endsWith(path2.sep) ? root : root + path2.sep;
    if (!db.startsWith(prefix))
      continue;
    if (best === void 0 || folder.length > best.length)
      best = folder;
  }
  return best ?? folders[0];
}
var SessionRegistry = class {
  constructor() {
    this.sessions = /* @__PURE__ */ new Map();
  }
  get size() {
    return this.sessions.size;
  }
  /** Every open session, in the order they were opened. */
  all() {
    return [...this.sessions.values()];
  }
  get(id) {
    return this.sessions.get(id);
  }
  /** The session for a database path, whatever spelling it arrives in. */
  byDbPath(dbPath) {
    return this.sessions.get(sessionIdForDb(dbPath));
  }
  /** Register a session and make it the active one (it was just opened). */
  add(session) {
    this.sessions.set(session.id, session);
    this.activeId = session.id;
  }
  /**
   * Forget a session. If it was the active one, the most recently added
   * survivor takes over — never a dangling id, which would make `resolve`
   * report 'active' and hand back undefined.
   */
  remove(id) {
    this.sessions.delete(id);
    if (this.activeId !== id)
      return;
    const survivors = this.all();
    this.activeId = survivors.length ? survivors[survivors.length - 1].id : void 0;
  }
  /** Note that a session's panel was focused. Unknown ids are ignored. */
  setActive(id) {
    if (this.sessions.has(id))
      this.activeId = id;
  }
  get active() {
    return this.activeId ? this.sessions.get(this.activeId) : void 0;
  }
  /**
   * Which session a command means — explicit id first, then "there is only
   * one", then the last focused panel.
   *
   * The 'only' step is not redundant with 'active': a command can arrive
   * before any panel has ever been focused (the Explorer context menu at
   * startup), and with a single session open there is nothing to be
   * ambiguous about.
   */
  resolve(explicitId) {
    if (explicitId) {
      const session = this.sessions.get(explicitId);
      if (session) {
        return {
          session,
          source: "explicit",
          detail: `named by the calling panel (${session.dbPath})`
        };
      }
    }
    const all = this.all();
    if (all.length === 1) {
      return {
        session: all[0],
        source: "only",
        detail: `the only open database (${all[0].dbPath})`
      };
    }
    const active = this.active;
    if (active) {
      return {
        session: active,
        source: "active",
        detail: `the last focused pipeline (${active.dbPath})`
      };
    }
    return { session: void 0, source: "none", detail: "no database is open" };
  }
};

// src/matlabTerminal.ts
var fs = __toESM(require("fs"));
var os = __toESM(require("os"));
var path3 = __toESM(require("path"));
var vscode3 = __toESM(require("vscode"));
function formatStamp(d) {
  const p = (n, w = 2) => String(n).padStart(w, "0");
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}.${p(d.getMilliseconds(), 3)}`;
}
function isMatlabExtensionAvailable() {
  return vscode3.extensions.getExtension("MathWorks.language-matlab") !== void 0;
}
function isMatlabTerminalOpen() {
  return vscode3.window.terminals.some((t) => t.name === "MATLAB");
}
async function runInMatlabTerminal(command, outputChannel2, sessionSlug2) {
  if (!isMatlabExtensionAvailable()) {
    return false;
  }
  try {
    const t0 = Date.now();
    const scriptPath = path3.join(
      os.tmpdir(),
      sessionSlug2 ? `scistack_run_${sessionSlug2}.m` : "scistack_run.m"
    );
    fs.writeFileSync(scriptPath, command, "utf-8");
    const tWritten = Date.now();
    outputChannel2?.appendLine(
      `runInMatlabTerminal: wrote ${command.length}-char script to ${scriptPath} [timing] write=${tWritten - t0}ms`
    );
    await vscode3.commands.executeCommand("matlab.openCommandWindow");
    const tOpened = Date.now();
    outputChannel2?.appendLine(
      `runInMatlabTerminal: [timing] openCommandWindow=${tOpened - tWritten}ms`
    );
    const terminal = vscode3.window.terminals.find((t) => t.name === "MATLAB");
    if (!terminal) {
      outputChannel2?.appendLine(
        "MathWorks extension found but MATLAB terminal not available."
      );
      return false;
    }
    const forMatlab = scriptPath.replace(/\\/g, "/");
    const runLine = `run('${forMatlab}');`;
    outputChannel2?.appendLine(`runInMatlabTerminal: sendText ${runLine}`);
    terminal.sendText(runLine);
    terminal.show();
    const tSent = Date.now();
    outputChannel2?.appendLine(
      `runInMatlabTerminal: [timing] sendText=${tSent - tOpened}ms, dispatch_total=${tSent - t0}ms, sent_at=${formatStamp(new Date(tSent))}`
    );
    return true;
  } catch (err) {
    outputChannel2?.appendLine(`Failed to send to MATLAB terminal: ${err}`);
    return false;
  }
}

// src/matlabRunTracker.ts
var MatlabRunTracker = class {
  constructor() {
    this.inFlight = /* @__PURE__ */ new Set();
    /**
     * The subset of in-flight runs that occupy the window's ONE MathWorks
     * MATLAB — see `noteSharedEngine`.
     */
    this.sharedEngine = /* @__PURE__ */ new Set();
    /**
     * Python runs in flight on this session's own server — see
     * `beginPythonRun`. Kept apart from `inFlight`: a Python run never holds
     * the lock between requests, so nothing MATLAB-specific may read it.
     */
    this.pythonInFlight = /* @__PURE__ */ new Set();
    this.refreshPending = false;
    /** The `run_done` that ended the last run said the server refreshes next. */
    this.serverRefreshes = false;
    this.finishedCallbacks = [];
  }
  /** Mark a MATLAB run as owning the database from now until its run_done. */
  begin(runId) {
    this.inFlight.add(runId);
  }
  /**
   * Record that this run went to the **shared** MATLAB — the MathWorks
   * terminal, or the clipboard destined for it — rather than to this
   * session's own sidecar.
   *
   * The distinction exists because only one of the two tiers is shared
   * between databases:
   *
   * - **sidecar** — `scistack_gui.matlab_sidecar._sidecar` is a *process*
   *   singleton, and every session has its own Python server process, so
   *   every session already has its own MATLAB. Two databases running
   *   through sidecars are as independent as two Python runs and must not
   *   block each other.
   * - **terminal / clipboard** — the MathWorks extension owns one MATLAB
   *   per VS Code window, and a SciStack script points it at one database
   *   with `configure_database` before doing anything else.
   *
   * Without this split the gate was exactly backwards: a sidecar run held
   * the mark for its whole duration (Python pushes a real `run_done`) and
   * blocked the other database pointlessly, while a terminal run — the one
   * that genuinely shares an engine — cleared it milliseconds after
   * dispatch.
   */
  noteSharedEngine(runId) {
    if (this.inFlight.has(runId))
      this.sharedEngine.add(runId);
  }
  /** Whether a run is currently occupying the window's shared MATLAB. */
  get sharedEngineActive() {
    return this.sharedEngine.size > 0;
  }
  /**
   * Clear a run's mark. Safe to call for every run_done — Python runs are
   * simply absent from the set. Returns whether this was a tracked MATLAB
   * run, and fires the finished callbacks once the last one clears.
   *
   * *refreshFollows*: the server's `run_done.refresh_follows` — its own
   * `dag_updated` comes next, so the withheld refresh must not be sent too
   * (2026-12-23: every MATLAB run redrew the canvas twice). Absent for a run
   * that ends here in the extension.
   */
  end(runId, refreshFollows = false) {
    if (!runId)
      return false;
    this.pythonInFlight.delete(runId);
    this.sharedEngine.delete(runId);
    const wasTracked = this.inFlight.delete(runId);
    if (wasTracked && this.inFlight.size === 0) {
      this.serverRefreshes = refreshFollows;
      this.finishedCallbacks.forEach((cb) => cb());
    }
    return wasTracked;
  }
  /** Whether any MATLAB run currently holds the database. */
  get isActive() {
    return this.inFlight.size > 0;
  }
  /**
   * Mark a run on this session's own Python server as writing the database,
   * from its `run_start` until its `run_done` (cleared by {@link end}).
   *
   * Why: the DB file-watcher cannot tell the server's own save from an
   * external write. A 15k-record save kept firing it, and the canvas rebuilt
   * mid-save, contending with the writer (26.5s vs 1.9s; scistack.log
   * 2026-09-25) and drawing the pre-save graph. Safe to call once per target
   * of a multi-target run: the id is a set member.
   */
  beginPythonRun(runId) {
    this.pythonInFlight.add(runId);
  }
  /** Whether this session's Python server is mid-run. */
  get pythonRunActive() {
    return this.pythonInFlight.size > 0;
  }
  /**
   * Forget every Python run. For when the server process is replaced: a
   * dead server sends no `run_done`, and a stuck mark would silence the
   * watcher for the rest of the session.
   */
  clearPythonRuns() {
    this.pythonInFlight.clear();
  }
  /**
   * Called by the DB file-watcher. Returns true when the caller should
   * refresh the DAG now; false when MATLAB owns the database, in which case
   * the change is remembered for {@link takeDeferredRefresh}; false too
   * while a Python run is in flight, but NOT remembered — that run's own
   * `dag_updated` (pushed after `run_done`) re-reads everything.
   */
  noteDbChange() {
    if (this.isActive) {
      this.refreshPending = true;
      return false;
    }
    if (this.pythonRunActive)
      return false;
    return true;
  }
  /**
   * Consume the deferred refresh, if any. Not `none` at most once per
   * withheld change — a MATLAB run that wrote nothing costs no re-fetch.
   * `'server'`: the change is drawn by the server's own refresh; send none.
   */
  takeDeferredRefresh() {
    if (!this.refreshPending)
      return "none";
    this.refreshPending = false;
    return this.serverRefreshes ? "server" : "send";
  }
  /** Register a callback fired when the LAST in-flight MATLAB run ends. */
  onAllFinished(callback) {
    this.finishedCallbacks.push(callback);
  }
};

// src/matlabConnectionGate.ts
function needsMatlabConnectionPrompt(matlabExtensionAvailable, matlabTerminalAlreadyOpen) {
  return matlabExtensionAvailable && !matlabTerminalAlreadyOpen;
}
function matlabHolder(sessions2, selfId) {
  return sessions2.find((s) => s.id !== selfId && s.matlabBusy)?.label;
}

// src/debuggerStatus.ts
function decideAttach(debugEnabled, status, allocatedPort) {
  if (!debugEnabled)
    return { attach: false };
  if (!status) {
    return allocatedPort === void 0 ? { attach: false } : { attach: true, port: allocatedPort };
  }
  if (status.state === "listening" && status.port !== null) {
    return { attach: true, port: status.port };
  }
  if (status.state === "failed") {
    return {
      attach: false,
      message: `SciStack: scistack.debug is on, but the Python server could not start its debugger (${status.error ?? "unknown error"}), so Run will not stop at breakpoints. Install debugpy into the server's interpreter (pip install debugpy) and restart, or turn scistack.debug off.`
    };
  }
  return {
    attach: false,
    message: "SciStack: scistack.debug was turned on after this server started; restart the server to enable breakpoints."
  };
}
var LIBRARY_MODULES = [
  "scifor",
  "scidb",
  "sciduckdb",
  "scicanonicalhash",
  "scistacklog",
  "scistack_gui",
  "scimatlab",
  "scistackplot",
  "scistackplotdb"
];
var STOP_ON_ERROR_FILTERS = ["userUnhandled"];
function attachConfiguration(name, port) {
  return {
    name,
    type: "debugpy",
    request: "attach",
    connect: { host: "127.0.0.1", port },
    justMyCode: true,
    rules: LIBRARY_MODULES.map((module2) => ({ module: module2, include: false }))
  };
}
function comboLabel(metadata) {
  if (!metadata || typeof metadata !== "object")
    return "";
  return Object.entries(metadata).filter(([key]) => !key.startsWith("__")).map(([key, value]) => `${key}=${String(value)}`).join(", ");
}
function stoppedMessage(functionName, combo) {
  const where = combo ? ` at ${combo}` : "";
  return `SciStack: ${functionName ?? "the function"} stopped on an error${where}. Continue to go on to the next combination.`;
}

// src/dagPanel.ts
var DEBUG_SESSION_BASE = "Attach to scistack-gui server";
var DagPanel = class {
  constructor(context, session, outputChannel2) {
    this.context = context;
    this.session = session;
    this.outputChannel = outputChannel2;
    this.disposables = [];
    this.disposeCallbacks = [];
    /** The "debugger unavailable" popup is shown once per panel, not per Run. */
    this.debugUnavailableWarned = false;
    this.watchingStops = false;
    this.runningCombo = "";
    /**
     * Which MATLAB runs currently own the DuckDB file lock. Shared with this
     * session's DB file-watcher, which must not refresh the DAG while MATLAB
     * has the database — see MatlabRunTracker. Per panel, i.e. per database:
     * a MATLAB run against one database must not defer the other's refreshes.
     */
    this.matlabRuns = new MatlabRunTracker();
    /** Called when this panel gains or loses focus — see `onDidChangeActive`. */
    this.activeCallbacks = [];
    this.panel = vscode4.window.createWebviewPanel(
      "scistack.dag",
      // The database is in the tab title because there can be several: with
      // two canvases both called "SciStack Pipeline" the tab bar says
      // nothing about which is which.
      `SciStack \u2014 ${session.label}`,
      vscode4.ViewColumn.One,
      {
        enableScripts: true,
        retainContextWhenHidden: true,
        localResourceRoots: [
          vscode4.Uri.file(path4.join(context.extensionPath, "dist", "webview"))
        ]
      }
    );
    this.panel.webview.html = this.getHtml();
    this.disposeCallbacks.push(plotThemeHost(context.globalState).add(this));
    this.panel.onDidChangeViewState(
      (e) => {
        for (const cb of this.activeCallbacks)
          cb(e.webviewPanel.active);
      },
      void 0,
      this.disposables
    );
    this.panel.webview.onDidReceiveMessage(
      async (msg) => {
        const method = msg.method;
        if (method === "report_client_build") {
          msg = { ...msg, params: this.session.reportWebviewBuild(msg.params) };
        }
        if (method === "restart_python") {
          try {
            await vscode4.commands.executeCommand("scistack.restartPython");
            this.panel.webview.postMessage({ id: msg.id, result: { ok: true } });
          } catch (err) {
            this.panel.webview.postMessage({
              id: msg.id,
              error: { message: String(err) }
            });
          }
          return;
        }
        if (method === "forget_canvas_graph") {
          relayGraph(this.session.id, null);
          this.panel.webview.postMessage({ id: msg.id, result: { ok: true } });
          return;
        }
        if (method === "set_plot_theme") {
          await answerSetPlotTheme(
            plotThemeHost(this.context.globalState),
            msg,
            this,
            this.outputChannel
          );
          return;
        }
        if (method === "open_plot_panel") {
          try {
            await vscode4.commands.executeCommand("scistack.openPlotPanel", {
              ...msg.params ?? {},
              // Name the database outright. A plot opened from THIS canvas
              // must read THIS database, whatever tab was focused last.
              sessionId: this.session.id
            });
            this.panel.webview.postMessage({ id: msg.id, result: { ok: true } });
          } catch (err) {
            this.panel.webview.postMessage({
              id: msg.id,
              error: { message: String(err) }
            });
          }
          return;
        }
        if (method === "pick_save_path") {
          try {
            const params = msg.params ?? {};
            const folder = vscode4.workspace.workspaceFolders?.[0]?.uri;
            const uri = await vscode4.window.showSaveDialog({
              defaultUri: folder ? vscode4.Uri.joinPath(folder, params.defaultName ?? "figure.png") : void 0,
              filters: {
                [params.filterName ?? "Images"]: params.formats ?? ["png", "svg", "pdf"]
              }
            });
            this.panel.webview.postMessage({
              id: msg.id,
              result: { path: uri?.fsPath ?? null }
            });
          } catch (err) {
            this.panel.webview.postMessage({
              id: msg.id,
              error: { message: String(err) }
            });
          }
          return;
        }
        if (method === "pick_open_path") {
          try {
            const params = msg.params ?? {};
            const uris = await vscode4.window.showOpenDialog({
              canSelectFiles: !params.folders,
              canSelectFolders: !!params.folders,
              canSelectMany: false,
              title: params.title,
              openLabel: params.openLabel,
              defaultUri: params.defaultPath ? vscode4.Uri.file(params.defaultPath) : vscode4.workspace.workspaceFolders?.[0]?.uri,
              filters: params.folders || !params.formats ? void 0 : { [params.filterName ?? "Files"]: params.formats }
            });
            this.panel.webview.postMessage({
              id: msg.id,
              result: { path: uris?.[0]?.fsPath ?? null }
            });
          } catch (err) {
            this.panel.webview.postMessage({
              id: msg.id,
              error: { message: String(err) }
            });
          }
          return;
        }
        if (method === "stop_waiting_for_matlab") {
          try {
            const params = msg.params ?? {};
            const runId = params.run_id;
            if (runId) {
              await this.session.python.request("stop_watching_matlab_run", {
                run_id: runId
              });
              this.matlabRuns.end(runId);
              this.panel.webview.postMessage({
                method: "run_done",
                params: {
                  run_id: runId,
                  success: false,
                  cancelled: true,
                  duration_ms: 0
                }
              });
              this.outputChannel.appendLine(
                `stop_waiting_for_matlab: stopped watching ${runId} on request`
              );
            }
            this.panel.webview.postMessage({ id: msg.id, result: { ok: true } });
          } catch (err) {
            this.panel.webview.postMessage({
              id: msg.id,
              error: { message: String(err) }
            });
          }
          return;
        }
        if (method === "open_external") {
          const url = (msg.params ?? {}).url;
          if (!isAllowedExternalUrl(url)) {
            this.outputChannel.appendLine(
              `open_external: refused non-GitHub URL ${String(url).slice(0, 120)}`
            );
            this.panel.webview.postMessage({
              id: msg.id,
              error: { message: "Only https://github.com links can be opened." }
            });
            return;
          }
          try {
            const opened = await vscode4.env.openExternal(vscode4.Uri.parse(url, true));
            this.outputChannel.appendLine(
              `open_external: ${url.split("?")[0]} (${url.length} chars) opened=${opened}`
            );
            this.panel.webview.postMessage({ id: msg.id, result: { ok: true, opened } });
          } catch (err) {
            this.outputChannel.appendLine(`open_external: failed: ${String(err)}`);
            this.panel.webview.postMessage({
              id: msg.id,
              error: { message: String(err) }
            });
          }
          return;
        }
        if (method === "reveal_in_os") {
          try {
            const filePath = (msg.params ?? {}).path;
            if (typeof filePath !== "string" || filePath === "") {
              throw new Error("reveal_in_os needs a file path");
            }
            await vscode4.commands.executeCommand("revealFileInOS", vscode4.Uri.file(filePath));
            this.outputChannel.appendLine(`reveal_in_os: ${filePath}`);
            this.panel.webview.postMessage({ id: msg.id, result: { ok: true } });
          } catch (err) {
            this.outputChannel.appendLine(`reveal_in_os: failed: ${String(err)}`);
            this.panel.webview.postMessage({
              id: msg.id,
              error: { message: String(err) }
            });
          }
          return;
        }
        if (method === "reveal_in_editor") {
          try {
            const params = msg.params ?? {};
            const result = await revealInEditor(params, this.outputChannel);
            this.panel.webview.postMessage({ id: msg.id, result });
          } catch (err) {
            this.panel.webview.postMessage({
              id: msg.id,
              error: { message: String(err) }
            });
          }
          return;
        }
        if (method === "start_run") {
          const params = msg.params ?? {};
          const language = params.language;
          const functionName = params.function_name;
          const variants = params.variants;
          this.outputChannel.appendLine(
            `start_run: function=${functionName ?? "<?>"} language=${language ?? "python"} variants=${variants ? variants.length : 0}`
          );
          this.runningFunction = functionName;
          this.runningCombo = "";
          if (language !== "matlab") {
            await this.ensureDebugAttached();
          }
          try {
            const result = await this.session.python.request(
              method,
              params
            );
            this.panel.webview.postMessage({ id: msg.id, result });
            if (result.host_execution_required && result.language === "matlab") {
              await this.handleMatlabRun(result.run_id, params);
            }
          } catch (err) {
            this.panel.webview.postMessage({
              id: msg.id,
              error: { message: String(err) }
            });
          }
          return;
        }
        if (method === "start_pipeline_run") {
          try {
            const result = await this.session.python.request(
              method,
              msg.params ?? {}
            );
            this.panel.webview.postMessage({ id: msg.id, result });
            if (result.host_execution_required && result.language === "matlab") {
              await this.handleMatlabPipelineRun(
                result.run_id,
                msg.params ?? {}
              );
            }
          } catch (err) {
            this.panel.webview.postMessage({
              id: msg.id,
              error: { message: String(err) }
            });
          }
          return;
        }
        try {
          const result = await this.session.python.request(
            method,
            msg.params ?? {}
          );
          if (method === "get_pipeline") {
            const graph = result;
            const relay = graph?.whole_pipeline === true;
            console.debug(
              `[side] get_pipeline '${graph?.pipeline_id}' ${relay ? "relayed" : "not relayed: not a whole pipeline"}`
            );
            if (relay)
              relayGraph(this.session.id, result);
          }
          this.panel.webview.postMessage({
            id: msg.id,
            result
          });
        } catch (err) {
          this.panel.webview.postMessage({
            id: msg.id,
            error: { message: String(err) }
          });
        }
      },
      void 0,
      this.disposables
    );
    this.panel.onDidDispose(() => {
      this.disposables.forEach((d) => d.dispose());
      for (const cb of this.disposeCallbacks)
        cb();
    }, null, this.disposables);
  }
  /**
   * Which editor group the pipeline canvas lives in. The Plot Studio opens in
   * the SAME group so it becomes a full-width sibling tab rather than a split;
   * reading it from the panel (instead of assuming ViewColumn.One) keeps that
   * true after the user drags the pipeline tab elsewhere.
   */
  get viewColumn() {
    return this.panel.viewColumn;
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
  async gateOnMatlabConnection() {
    if (!needsMatlabConnectionPrompt(isMatlabExtensionAvailable(), isMatlabTerminalOpen())) {
      return false;
    }
    const choice = await vscode4.window.showInformationMessage(
      "MATLAB is not connected to VS Code yet. Connect now, then click Run again once MATLAB is ready.",
      "Connect",
      "Cancel"
    );
    if (choice === "Connect") {
      await vscode4.commands.executeCommand("matlab.openCommandWindow");
      this.outputChannel.appendLine(
        "gateOnMatlabConnection: opened the MATLAB command window \u2014 connecting, not dispatching a run"
      );
    } else {
      this.outputChannel.appendLine("gateOnMatlabConnection: user declined to connect");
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
  async refuseIfMatlabBusyElsewhere() {
    const holder = matlabHolder(
      this.session.manager.everything().map((s) => ({
        id: s.id,
        label: s.label,
        // The SHARED engine only — a sidecar run is this session's own
        // MATLAB process and blocks nobody.
        matlabBusy: s.dagPanel?.matlabRuns.sharedEngineActive ?? false
      })),
      this.session.id
    );
    if (!holder)
      return false;
    const message = `SciStack: MATLAB is running ${holder} right now. One MATLAB session can only be pointed at one database at a time \u2014 wait for that run to finish, then click Run again.`;
    this.outputChannel.appendLine(
      `refuseIfMatlabBusyElsewhere: ${this.session.label} blocked \u2014 MATLAB is held by ${holder}`
    );
    await vscode4.window.showWarningMessage(message);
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
  async watchMatlabRun(runId, label, nodeId) {
    try {
      await this.session.python.request("watch_matlab_terminal_run", {
        run_id: runId,
        label,
        // So the run's failures (from its .done marker) land on this node.
        node_id: nodeId ?? null
      });
      this.outputChannel.appendLine(
        `watchMatlabRun: ${runId} handed to the run watcher \u2014 the node resolves when MATLAB reports, not now`
      );
      return true;
    } catch (err) {
      this.outputChannel.appendLine(
        `watchMatlabRun: could not watch ${runId} (${err}) \u2014 falling back to resolving on dispatch`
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
  async dispatchMatlabCommand(command, runId, warnings) {
    const sent = await runInMatlabTerminal(
      command,
      this.outputChannel,
      sessionSlug(this.session.id)
    );
    if (sent) {
      if (runId)
        this.matlabRuns.noteSharedEngine(runId);
      this.outputChannel.appendLine("dispatchMatlabCommand: sent to MATLAB terminal");
      vscode4.window.showInformationMessage("Running in MATLAB terminal...");
      return "terminal";
    }
    if (runId) {
      try {
        const sidecarResult = await this.session.python.request(
          "start_matlab_sidecar_run",
          { command, run_id: runId, warnings: warnings ?? [] }
        );
        if (sidecarResult.sidecar_available) {
          this.outputChannel.appendLine(
            "dispatchMatlabCommand: dispatched via standalone MATLAB sidecar"
          );
          vscode4.window.showInformationMessage(
            "Running via standalone MATLAB sidecar..."
          );
          return "sidecar";
        }
        this.outputChannel.appendLine(
          "dispatchMatlabCommand: sidecar unavailable (matlab not on PATH)"
        );
      } catch (err) {
        this.outputChannel.appendLine(
          `dispatchMatlabCommand: sidecar dispatch failed: ${err}`
        );
      }
    }
    if (runId)
      this.matlabRuns.noteSharedEngine(runId);
    await vscode4.env.clipboard.writeText(command);
    this.outputChannel.appendLine(
      "dispatchMatlabCommand: no MATLAB terminal or sidecar available, copied to clipboard"
    );
    vscode4.window.showInformationMessage(
      "MATLAB command copied to clipboard. Paste into MATLAB to run."
    );
    return "clipboard";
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
  async handleMatlabRun(runId, params) {
    const functionName = params.function_name;
    this.outputChannel.appendLine(
      `handleMatlabRun: requesting generate_matlab_command for ${functionName ?? "<?>"}`
    );
    const finish = (success, cancelled = false) => {
      this.matlabRuns.end(runId);
      this.panel.webview.postMessage({
        method: "run_done",
        params: { run_id: runId, success, duration_ms: 0, cancelled }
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
        "generate_matlab_command",
        // run_id is what makes the generated script report for itself: the
        // generator emits scidb.run_marker calls only for a run something
        // is watching (a preview or a clipboard copy passes none).
        { ...params, run_id: runId }
      );
      const command = result.command;
      this.outputChannel.appendLine(
        `handleMatlabRun: got command (${command.length} chars)`
      );
      const tier = await this.dispatchMatlabCommand(command, runId, void 0);
      if (tier !== "sidecar") {
        const watched = await this.watchMatlabRun(
          runId,
          functionName ?? runId,
          params.node_id
        );
        if (!watched)
          finish(true);
      }
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      this.outputChannel.appendLine(`handleMatlabRun: failed: ${msg}`);
      this.panel.webview.postMessage({
        method: "run_output",
        params: { run_id: runId, text: `Error: ${msg}
` }
      });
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
  beginMatlabRun(runId) {
    this.matlabRuns.begin(runId);
    this.outputChannel.appendLine(
      `MATLAB run ${runId} in flight \u2014 DAG refreshes deferred until it finishes`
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
  async handleMatlabPipelineRun(runId, params) {
    const pipelineId = params.pipeline_id;
    this.outputChannel.appendLine(
      `handleMatlabPipelineRun: requesting generate_matlab_pipeline_command for ${pipelineId ?? "<?>"} (run_id=${runId})`
    );
    const emit = (text2) => {
      this.panel.webview.postMessage({
        method: "run_output",
        params: { run_id: runId, text: text2 }
      });
    };
    const finish = (success, cancelled = false) => {
      this.matlabRuns.end(runId);
      this.panel.webview.postMessage({
        method: "run_done",
        params: { run_id: runId, success, duration_ms: 0, cancelled }
      });
    };
    if (await this.gateOnMatlabConnection()) {
      emit("MATLAB is not connected yet \u2014 connect, then click Run again once it is ready.\n");
      finish(false, true);
      return;
    }
    if (await this.refuseIfMatlabBusyElsewhere()) {
      emit("MATLAB is busy with another database \u2014 wait for that run to finish.\n");
      finish(false, true);
      return;
    }
    this.beginMatlabRun(runId);
    try {
      const result = await this.session.python.request(
        "generate_matlab_pipeline_command",
        { ...params, run_id: runId }
      );
      const command = result.command;
      this.outputChannel.appendLine(
        `handleMatlabPipelineRun: got command (${command.length} chars)`
      );
      for (const w of result.warnings ?? []) {
        emit(`\u26A0 ${w}
`);
      }
      const tier = await this.dispatchMatlabCommand(command, runId, result.warnings);
      if (tier !== "sidecar") {
        if (tier === "terminal") {
          emit("\u25B6 Sent whole-pipeline script to MATLAB terminal...\n");
        } else {
          emit("MATLAB pipeline script copied to clipboard. Paste into MATLAB to run.\n");
        }
        const watched = await this.watchMatlabRun(runId, pipelineId ?? runId);
        if (!watched)
          finish(true);
      }
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      this.outputChannel.appendLine(`handleMatlabPipelineRun: failed: ${msg}`);
      emit(`Error: ${msg}
`);
      finish(false);
    }
  }
  /**
   * Post a notification message to the Webview (from Python push notifications).
   */
  postMessage(msg) {
    this.panel.webview.postMessage(msg);
  }
  /**
   * Ensure a debugpy attach session is active before a Run begins, so
   * breakpoints inside user functions get hit. No-op if scistack.debug is
   * disabled or a session is already attached.
   */
  async ensureDebugAttached() {
    const cfg = vscode4.workspace.getConfiguration("scistack");
    if (!cfg.get("debug", false))
      return;
    if (this.debugSession) {
      await this.applyStopOnError();
      return;
    }
    const existing = this.findExistingDebugSession();
    if (existing) {
      this.debugSession = existing;
      await this.applyStopOnError();
      return;
    }
    const decision = decideAttach(
      true,
      this.session.python.debuggerStatus,
      this.session.debugPort ?? cfg.get("debugPort", 5678)
    );
    if (!decision.attach) {
      if (decision.message) {
        this.outputChannel.appendLine(decision.message);
        if (!this.debugUnavailableWarned) {
          this.debugUnavailableWarned = true;
          vscode4.window.showWarningMessage(decision.message);
        }
      }
      return;
    }
    const port = decision.port;
    const folder = this.session.projectRoot ? vscode4.workspace.getWorkspaceFolder(vscode4.Uri.file(this.session.projectRoot)) : vscode4.workspace.workspaceFolders?.[0];
    this.watchForStops();
    const started = await vscode4.debug.startDebugging(
      folder,
      attachConfiguration(this.debugSessionName(), port)
    );
    if (!started) {
      this.outputChannel.appendLine(
        "Warning: failed to start debugpy attach session. Is the server running with scistack.debug enabled?"
      );
      return;
    }
    this.debugSession = vscode4.debug.activeDebugSession ?? this.findExistingDebugSession();
    await this.applyStopOnError();
  }
  /**
   * Ask the session to stop on the line where the user's function raises
   * (VS Code's "User Uncaught Exceptions"). VS Code sends its own checkboxes
   * when a session starts and again when breakpoints change, so this is sent
   * after each, and before each Run. Failing only loses the stop, so it is
   * logged, not raised.
   */
  async applyStopOnError() {
    const cfg = vscode4.workspace.getConfiguration("scistack");
    const session = this.debugSession;
    if (!session || !cfg.get("debugStopOnError", true))
      return;
    try {
      await session.customRequest("setExceptionBreakpoints", {
        filters: STOP_ON_ERROR_FILTERS
      });
      this.outputChannel.appendLine(
        `[debugger] stop on error: ${STOP_ON_ERROR_FILTERS.join(", ")} set on ${session.name}`
      );
    } catch (err) {
      this.outputChannel.appendLine(`[debugger] could not set stop on error: ${String(err)}`);
    }
  }
  /**
   * Once per panel: say which combination the debugger stopped on, and keep
   * the stop setting after VS Code re-sends its breakpoints.
   */
  watchForStops() {
    if (this.watchingStops)
      return;
    this.watchingStops = true;
    const name = this.debugSessionName();
    const tracker = vscode4.debug.registerDebugAdapterTrackerFactory("debugpy", {
      createDebugAdapterTracker: (session) => session.name !== name ? void 0 : {
        onDidSendMessage: (message) => {
          if (message.type !== "event" || message.event !== "stopped" || message.body?.reason !== "exception") {
            return;
          }
          const text2 = stoppedMessage(this.runningFunction, this.runningCombo);
          this.outputChannel.appendLine(`[debugger] ${text2}`);
          vscode4.window.showInformationMessage(text2);
        }
      }
    });
    const breakpoints = vscode4.debug.onDidChangeBreakpoints(() => {
      void this.applyStopOnError();
    });
    this.disposables.push(tracker, breakpoints);
  }
  /** The combination a run is on, for the stop message (from `run_progress`). */
  noteRunProgress(params) {
    if (params.event !== "combo_start")
      return;
    this.runningCombo = comboLabel(params.metadata);
  }
  /**
   * Detach the debug session (called when run_done arrives).
   */
  async stopDebugSession() {
    const session = this.debugSession ?? this.findExistingDebugSession();
    this.debugSession = void 0;
    if (session) {
      await vscode4.debug.stopDebugging(session);
    }
  }
  findExistingDebugSession() {
    const active = vscode4.debug.activeDebugSession;
    if (active && active.name === this.debugSessionName())
      return active;
    return void 0;
  }
  /** This canvas's debug session name — see DEBUG_SESSION_BASE. */
  debugSessionName() {
    return `${DEBUG_SESSION_BASE} (${this.session.label})`;
  }
  /**
   * Reveal the panel if it's hidden.
   *
   * In its own column, not ViewColumn.One: with several canvases open the
   * user may well have dragged one into a split, and revealing it into
   * column one would move their tab for them.
   */
  reveal() {
    this.panel.reveal(this.panel.viewColumn ?? vscode4.ViewColumn.One);
  }
  /** Close this canvas. Its dispose callbacks close the session with it. */
  dispose() {
    this.panel.dispose();
  }
  /**
   * Register a callback for when the panel is disposed.
   */
  onDidDispose(callback) {
    this.disposeCallbacks.push(callback);
  }
  /**
   * Register a callback for when this panel gains or loses focus.
   *
   * This is how a Command Palette invocation finds its database: with two
   * canvases open, "the one you are looking at" is the only sensible
   * default, and nothing else in VS Code reports it for a webview.
   */
  onDidChangeActive(callback) {
    this.activeCallbacks.push(callback);
  }
  getHtml() {
    const webviewDir = path4.join(this.context.extensionPath, "dist", "webview");
    const webview = this.panel.webview;
    const scriptUri = webview.asWebviewUri(
      vscode4.Uri.file(path4.join(webviewDir, "index.js"))
    );
    const styleUri = webview.asWebviewUri(
      vscode4.Uri.file(path4.join(webviewDir, "index.css"))
    );
    const nonce = getNonce2();
    const session = JSON.stringify({
      id: this.session.id,
      dbName: this.session.label,
      dbPath: this.session.dbPath
    });
    return `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <meta http-equiv="Content-Security-Policy"
        content="${webviewCsp(webview.cspSource, nonce)}" />
  <link rel="stylesheet" href="${styleUri}" />
  <title>SciStack \u2014 ${this.session.label}</title>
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
};
function getNonce2() {
  let text2 = "";
  const possible = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
  for (let i = 0; i < 32; i++) {
    text2 += possible.charAt(Math.floor(Math.random() * possible.length));
  }
  return text2;
}

// src/failureReporter.ts
var path5 = __toESM(require("path"));
var vscode5 = __toESM(require("vscode"));

// src/runFailures.ts
var OTHER_KEY = "";
function readRunFailures(raw) {
  const value = raw ?? {};
  return {
    by_node: value.by_node && typeof value.by_node === "object" ? value.by_node : {},
    other: Array.isArray(value.other) ? value.other : []
  };
}
function diagnosticMessage(g) {
  const example = g.combos?.length ? `, e.g. ${g.combos[0]}` : "";
  const label = g.blame_label ? `${g.blame_label}. ` : "";
  return `${label}${g.fn_name}: ${g.reason} \u2014 ${g.count} combo(s) failed${example}`;
}
function entriesFor(groups) {
  return groups.filter((g) => !g.no_data && g.user_frame).map((g) => ({
    file: g.user_frame.file,
    line: g.user_frame.line,
    message: diagnosticMessage(g)
  }));
}
function nextDiagnosticState(prev, failures) {
  const next = new Map(prev);
  for (const [nodeId, groups] of Object.entries(failures.by_node)) {
    next.set(nodeId, entriesFor(groups));
  }
  next.set(OTHER_KEY, entriesFor(failures.other));
  for (const [key, entries] of next) {
    if (!entries.length)
      next.delete(key);
  }
  return next;
}
function entriesByFile(state) {
  const out = /* @__PURE__ */ new Map();
  for (const entries of state.values()) {
    for (const e of entries) {
      const list = out.get(e.file) ?? [];
      list.push(e);
      out.set(e.file, list);
    }
  }
  return out;
}
function allGroups(failures) {
  return [...Object.values(failures.by_node).flat(), ...failures.other].filter(
    (g) => !g.no_data
  );
}
function failureNotice(failures, opts) {
  if (opts.cancelled)
    return null;
  const groups = allGroups(failures);
  if (!groups.length)
    return null;
  const combos = groups.reduce((n, g) => n + (g.count || 0), 0);
  const fns = [...new Set(groups.map((g) => g.fn_name).filter(Boolean))];
  const first = groups[0].reason.length > 140 ? groups[0].reason.slice(0, 139) + "\u2026" : groups[0].reason;
  const where = groups[0].user_frame ? ` (${basename2(groups[0].user_frame.file)}:${groups[0].user_frame.line})` : "";
  const stopped = opts.stopped ? " \u2014 stopped at the first failure" : "";
  const more = groups.length > 1 ? ` (+${groups.length - 1} more reason(s))` : "";
  const nodeGroup = groups.find((g) => g.node_id);
  return {
    message: `SciStack: ${combos} combo(s) failed in ${fns.join(", ") || "the run"}${stopped}: ${groups[0].blame_label ? groups[0].blame_label + " \u2014 " : ""}${first}${where}${more}`,
    nodeId: nodeGroup?.node_id ?? void 0
  };
}
function basename2(file) {
  const parts = file.split(/[\\/]/);
  return parts[parts.length - 1] || file;
}

// src/failureReporter.ts
var SHOW_FAILURES = "Show failures";
var OPEN_LOG = "Open log";
var FailureReporter = class {
  constructor(name, log, logPath, showFailures) {
    this.log = log;
    this.logPath = logPath;
    this.showFailures = showFailures;
    this.state = /* @__PURE__ */ new Map();
    this.collection = vscode5.languages.createDiagnosticCollection(`scistack:${name}`);
  }
  onRunDone(params) {
    const failures = readRunFailures(params.failures);
    this.state = nextDiagnosticState(this.state, failures);
    this.collection.clear();
    let total = 0;
    for (const [file, entries] of entriesByFile(this.state)) {
      this.collection.set(
        vscode5.Uri.file(file),
        entries.map((e) => {
          const line = Math.max(0, e.line - 1);
          const d = new vscode5.Diagnostic(
            new vscode5.Range(line, 0, line, Number.MAX_SAFE_INTEGER),
            e.message,
            vscode5.DiagnosticSeverity.Error
          );
          d.source = "SciStack";
          return d;
        })
      );
      total += entries.length;
    }
    this.log.appendLine(
      `[failures] run_done ${params.run_id}: ${Object.keys(failures.by_node).length} node(s) covered, ${total} Problems entr${total === 1 ? "y" : "ies"} now shown`
    );
    const notice = failureNotice(failures, {
      cancelled: Boolean(params.cancelled),
      stopped: Boolean(params.stopped)
    });
    if (!notice)
      return;
    void vscode5.window.showErrorMessage(notice.message, SHOW_FAILURES, OPEN_LOG).then(async (picked) => {
      if (picked === SHOW_FAILURES) {
        this.showFailures(notice.nodeId);
      } else if (picked === OPEN_LOG) {
        try {
          const doc = await vscode5.workspace.openTextDocument(this.logPath);
          const editor = await vscode5.window.showTextDocument(doc, { preview: false });
          const end = doc.lineCount - 1;
          editor.revealRange(new vscode5.Range(end, 0, end, 0), vscode5.TextEditorRevealType.InCenter);
        } catch (err) {
          this.log.appendLine(`[failures] could not open ${this.logPath}: ${err}`);
        }
      }
    });
  }
  dispose() {
    this.collection.dispose();
  }
};
var LOG_FILE_NAME = "scistack.log";
function logPathFor(dbPath) {
  return path5.join(path5.dirname(dbPath), LOG_FILE_NAME);
}

// src/pythonProcess.ts
var import_child_process = require("child_process");
var readline = __toESM(require("readline"));
var vscode6 = __toESM(require("vscode"));

// src/rpcPending.ts
var EXPIRED_MEMORY = 100;
var PendingRequests = class {
  constructor(log, now = Date.now) {
    this.log = log;
    this.now = now;
    this.entries = /* @__PURE__ */ new Map();
    this.expired = /* @__PURE__ */ new Map();
  }
  /**
   * Register request `id` and return the promise its response settles.
   * `timeoutMs <= 0` disables the backstop.
   */
  open(id, method, timeoutMs) {
    return new Promise((resolve3, reject) => {
      const startedAt = this.now();
      const timer = timeoutMs > 0 ? setTimeout(() => {
        if (!this.entries.has(id))
          return;
        const elapsed = this.now() - startedAt;
        this.log.appendLine(
          `RPC timeout: ${method} (id=${id}) got no response in ${elapsed}ms. The Python server may have dropped the request \u2014 check the stderr above for a traceback.`
        );
        this.rememberExpired(id, { method, startedAt, timedOutAt: this.now() });
        this.take(id)?.reject(new Error(
          `SciStack: no response from the Python server for '${method}' after ${Math.round(elapsed / 1e3)}s.`
        ));
      }, timeoutMs) : null;
      this.entries.set(id, { resolve: resolve3, reject, method, startedAt, timer });
    });
  }
  /** Deliver a response. Returns false when no request was waiting for it. */
  resolve(id, result) {
    const entry = this.take(id);
    if (!entry) {
      this.logUnmatched(id);
      return false;
    }
    entry.resolve(result);
    return true;
  }
  /** Deliver an error response. Returns false when nothing was waiting. */
  reject(id, message) {
    const entry = this.take(id);
    if (!entry) {
      this.logUnmatched(id);
      return false;
    }
    this.log.appendLine(
      `RPC error: ${entry.method} (id=${id}, ${this.now() - entry.startedAt}ms): ${message}`
    );
    entry.reject(new Error(message));
    return true;
  }
  /** Fail one request without a server response (e.g. the write failed). */
  fail(id, error) {
    this.take(id)?.reject(error);
  }
  /** Fail every outstanding request — the process is gone. */
  failAll(error) {
    for (const id of [...this.entries.keys()])
      this.fail(id, error);
  }
  get size() {
    return this.entries.size;
  }
  take(id) {
    const entry = this.entries.get(id);
    if (!entry)
      return void 0;
    if (entry.timer)
      clearTimeout(entry.timer);
    this.entries.delete(id);
    return entry;
  }
  rememberExpired(id, info) {
    this.expired.set(id, info);
    if (this.expired.size > EXPIRED_MEMORY) {
      const oldest = this.expired.keys().next().value;
      this.expired.delete(oldest);
    }
  }
  /**
   * A response nobody is waiting for. When it is a request the backstop gave
   * up on, say so with the numbers: "answered 40s after we stopped listening"
   * is what distinguishes a timeout that is too short from a lost request.
   */
  logUnmatched(id) {
    const late = this.expired.get(id);
    if (late) {
      this.expired.delete(id);
      const now = this.now();
      this.log.appendLine(
        `RPC late response: ${late.method} (id=${id}) answered after ${now - late.startedAt}ms, ${now - late.timedOutAt}ms after the timeout gave up on it \u2014 result dropped. If this is routine, raise scistack.rpcTimeoutMs or move the method onto a job.`
      );
      return;
    }
    this.log.appendLine(
      `[stdout] response for unknown request id=${id} \u2014 ignored`
    );
  }
};

// src/pythonProcess.ts
var STDERR_TAIL_LINES = 200;
var PythonProcess = class {
  constructor(pythonPath, args, outputChannel2, options = {}) {
    this.pythonPath = pythonPath;
    this.outputChannel = outputChannel2;
    this.nextId = 1;
    this.notificationHandlers = [];
    /** Listeners for startup `progress` lines (the status notification). */
    this.progressHandlers = [];
    this.readyResolve = null;
    this.readyReject = null;
    this.readyTimer = null;
    this.readyTimeoutMs = 0;
    /** Ring of recent stderr lines, so a failed start can report why. */
    this.stderrTail = [];
    this.exitCode = null;
    this.args = args;
    this.pending = new PendingRequests(outputChannel2);
    this.outputChannel.appendLine(`Spawning: ${pythonPath} ${args.join(" ")}`);
    const childEnv = { ...process.env };
    if (options.debugPort !== void 0) {
      childEnv.SCISTACK_GUI_DEBUG = "1";
      childEnv.SCISTACK_GUI_DEBUG_PORT = String(options.debugPort);
      this.outputChannel.appendLine(
        `debugpy listener will start on 127.0.0.1:${options.debugPort} (attach via "Attach to scistack-gui server" launch config)`
      );
    }
    this.proc = (0, import_child_process.spawn)(pythonPath, args, {
      stdio: ["pipe", "pipe", "pipe"],
      env: childEnv,
      cwd: options.cwd
    });
    this.closed = new Promise((resolve3) => {
      this.proc.on("close", () => resolve3());
    });
    const rl = readline.createInterface({ input: this.proc.stdout });
    rl.on("line", (line) => this.handleLine(line));
    this.proc.stderr?.on("data", (data) => {
      const text2 = data.toString().trimEnd();
      this.outputChannel.appendLine(text2);
      for (const line of text2.split("\n")) {
        this.stderrTail.push(line);
      }
      if (this.stderrTail.length > STDERR_TAIL_LINES) {
        this.stderrTail.splice(0, this.stderrTail.length - STDERR_TAIL_LINES);
      }
    });
    this.proc.on("exit", (code, signal) => {
      this.exitCode = code;
      const msg = `Python process exited (code=${code}, signal=${signal})`;
      this.outputChannel.appendLine(msg);
      this.pending.failAll(new Error(msg));
      if (this.readyReject) {
        if (this.readyTimer) {
          clearTimeout(this.readyTimer);
          this.readyTimer = null;
        }
        this.readyReject(new Error(msg));
        this.readyResolve = null;
        this.readyReject = null;
      }
    });
    this.proc.on("error", (err) => {
      this.outputChannel.appendLine(`Python process error: ${err.message}`);
      if (this.readyReject) {
        if (this.readyTimer) {
          clearTimeout(this.readyTimer);
          this.readyTimer = null;
        }
        this.readyReject(err);
        this.readyResolve = null;
        this.readyReject = null;
      }
    });
  }
  /**
   * Wait until the child has closed its stdio, or `timeoutMs` elapses.
   *
   * The ready promise can reject (on 'exit', or on the inactivity timer)
   * while the last stderr chunk is still queued, so a diagnostic report must
   * wait for 'close' or it can quote an empty traceback.
   */
  whenClosed(timeoutMs = 2e3) {
    return Promise.race([
      this.closed,
      new Promise((resolve3) => setTimeout(resolve3, timeoutMs))
    ]);
  }
  /** Recent stderr from the child process (oldest first). */
  getStderr() {
    return this.stderrTail.join("\n");
  }
  /** Exit code, or null while the process is still running. */
  getExitCode() {
    return this.exitCode;
  }
  /** Why this process can no longer take a request, or null while it can. */
  deadReason() {
    if (this.exitCode !== null)
      return `it exited with code ${this.exitCode}`;
    if (this.proc.killed)
      return "it was stopped";
    if (!this.proc.stdin || this.proc.stdin.destroyed)
      return "its input stream is closed";
    return null;
  }
  /**
   * Wait for the Python server to signal readiness.
   * Returns the ready notification params (db_name, schema_keys).
   *
   * The ``timeoutMs`` is an *inactivity* timeout: it resets whenever a
   * ``progress`` notification arrives from the server. This lets slow-but-
   * progressing startups (e.g. projects on network drives) complete
   * without falsely timing out, while still killing a truly stuck server.
   */
  waitForReady(timeoutMs) {
    this.readyTimeoutMs = timeoutMs;
    return new Promise((resolve3, reject) => {
      this.readyResolve = resolve3;
      this.readyReject = reject;
      this.resetReadyTimer(timeoutMs);
    });
  }
  resetReadyTimer(timeoutMs) {
    if (this.readyTimer) {
      clearTimeout(this.readyTimer);
    }
    this.readyTimer = setTimeout(() => {
      this.readyTimer = null;
      if (this.readyReject) {
        this.readyReject(new Error(
          `Python server did not become ready within ${timeoutMs}ms of silence (no progress notification received).`
        ));
        this.readyResolve = null;
        this.readyReject = null;
      }
    }, timeoutMs);
  }
  /**
   * Send a JSON-RPC request and return a promise for the result.
   *
   * Every request carries a timeout. The server is supposed to answer every
   * request exactly once — long work is reported asynchronously through
   * run_output/run_done notifications, not by holding an RPC open — so a
   * response that never arrives means the server lost the request, and
   * without a timeout that wedges the caller permanently with no error
   * anywhere. (That is precisely how a MATLAB-locked database used to hang
   * the whole GUI; see scistack_gui/server.py::_handle_request.) The
   * timeout is a backstop, not a work limit: it is deliberately generous
   * and configurable via `scistack.rpcTimeoutMs`.
   */
  request(method, params) {
    const gone = this.deadReason();
    if (gone) {
      this.outputChannel.appendLine(`RPC refused: ${method} \u2014 ${gone}`);
      return Promise.reject(new Error(
        `SciStack: the Python server is not running (${gone}). Reopen the pipeline (or run "SciStack: Restart Python") and try again.`
      ));
    }
    const id = this.nextId++;
    const timeoutMs = vscode6.workspace.getConfiguration("scistack").get("rpcTimeoutMs", 3e5);
    const reply = this.pending.open(id, method, timeoutMs);
    const msg = JSON.stringify({ jsonrpc: "2.0", method, params, id });
    this.proc.stdin?.write(msg + "\n", (err) => {
      if (err) {
        this.outputChannel.appendLine(`RPC write failed: ${method} \u2014 ${err.message}`);
        this.pending.fail(id, new Error(
          `SciStack: could not send '${method}' to the Python server (${err.message}). It may have exited \u2014 check the SciStack output channel.`
        ));
      }
    });
    return reply;
  }
  /**
   * Register a handler for push notifications from Python.
   */
  onNotification(handler) {
    this.notificationHandlers.push(handler);
  }
  /**
   * Register a handler for startup `progress` lines. These never reach
   * `onNotification` handlers: they are startup-only, consumed here.
   */
  onProgress(handler) {
    this.progressHandlers.push(handler);
  }
  /**
   * Kill the Python process.
   */
  kill() {
    this.proc.kill();
  }
  handleLine(line) {
    let msg;
    try {
      msg = JSON.parse(line);
    } catch {
      this.outputChannel.appendLine(`[stdout non-JSON] ${line}`);
      return;
    }
    if ("id" in msg && msg.id !== null && msg.id !== void 0) {
      const id = msg.id;
      if ("error" in msg) {
        this.pending.reject(id, msg.error.message);
      } else {
        this.pending.resolve(id, msg.result);
      }
      return;
    }
    const method = msg.method;
    const params = msg.params ?? {};
    if (method === "progress") {
      this.outputChannel.appendLine(`  ${params.message}`);
      for (const handler of this.progressHandlers)
        handler(String(params.message ?? ""));
      if (this.readyResolve) {
        this.resetReadyTimer(this.readyTimeoutMs);
      }
      return;
    }
    if (method === "ready" && this.readyResolve) {
      if (this.readyTimer) {
        clearTimeout(this.readyTimer);
        this.readyTimer = null;
      }
      this.serverVersion = params.version ?? null;
      this.debuggerStatus = params.debugger;
      if (this.debuggerStatus) {
        const d = this.debuggerStatus;
        this.outputChannel.appendLine(
          `debugger: ${d.state}${d.port !== null ? ` on 127.0.0.1:${d.port}` : ""}${d.error ? ` \u2014 ${d.error}` : ""}`
        );
      }
      this.readyResolve(params);
      this.readyResolve = null;
      this.readyReject = null;
      return;
    }
    if (method === "error") {
      this.outputChannel.appendLine(`Server error: ${params.message}`);
      if (this.readyReject) {
        if (this.readyTimer) {
          clearTimeout(this.readyTimer);
          this.readyTimer = null;
        }
        this.readyReject(new Error(params.message));
        this.readyResolve = null;
        this.readyReject = null;
      }
      return;
    }
    for (const handler of this.notificationHandlers) {
      handler(method, params);
    }
  }
};

// src/startupStatus.ts
var STARTUP_INITIAL_STATUS = "Starting Python\u2026";
function startupStatusMessage(lastProgress, elapsedMs) {
  const status = lastProgress?.trim() || STARTUP_INITIAL_STATUS;
  return `${status} (${formatElapsed(elapsedMs)})`;
}
function formatElapsed(elapsedMs) {
  const total = Math.max(0, Math.floor(elapsedMs / 1e3));
  const minutes = Math.floor(total / 60);
  const seconds = total % 60;
  if (minutes === 0)
    return `${seconds}s`;
  return `${minutes}m ${String(seconds).padStart(2, "0")}s`;
}

// src/versionCheck.ts
var DEV_VERSION = "0.0.0";
function compareRelease(clientLabel, clientVersion, serverVersion) {
  if (clientVersion === DEV_VERSION) {
    return { kind: "skipped", reason: `${clientLabel} is an unstamped dev build` };
  }
  if (!serverVersion)
    return { kind: "server-unreported" };
  if (serverVersion === DEV_VERSION || /\.dev\d|\+/.test(serverVersion)) {
    return { kind: "skipped", reason: `scistack-gui ${serverVersion} is a dev build` };
  }
  return serverVersion === clientVersion ? { kind: "match" } : { kind: "differ" };
}
function checkServerVersion(extensionVersion, serverVersion) {
  const cmp = compareRelease("extension", extensionVersion, serverVersion);
  if (cmp.kind === "server-unreported") {
    return {
      kind: "mismatch",
      message: `SciStack extension ${extensionVersion} is talking to a scistack-gui Python package that did not report its version (older than this extension). Run: pip install scistack-gui==${extensionVersion}`
    };
  }
  if (cmp.kind === "differ") {
    return {
      kind: "mismatch",
      message: `SciStack extension ${extensionVersion} does not match the installed scistack-gui Python package ${serverVersion}. Things may break. Run: pip install scistack-gui==${extensionVersion}`
    };
  }
  return cmp;
}
function checkWebviewVersion(bundleVersion, serverVersion) {
  if (!bundleVersion) {
    return { kind: "skipped", reason: "webview bundle did not report a version" };
  }
  const cmp = compareRelease("webview bundle", bundleVersion, serverVersion);
  if (cmp.kind === "server-unreported" || cmp.kind === "differ") {
    return {
      kind: "mismatch",
      message: `The SciStack view is running a webview bundle from release ${bundleVersion}, but the scistack-gui Python package is ${serverVersion ?? "(older than the version handshake)"}. Check "Developer: Show Running Extensions" for a second SciStack copy, or rebuild both frontend bundles in a dev checkout.`
    };
  }
  return cmp;
}

// src/webviewBuild.ts
function text(value, fallback) {
  return typeof value === "string" && value ? value : fallback;
}
function prepareBuildReport(raw, extension, serverVersion) {
  const bundle = raw ?? {};
  const bundleVersion = typeof bundle.version === "string" ? bundle.version : null;
  const verdict = checkWebviewVersion(bundleVersion, serverVersion);
  const line = `[webview] ${text(bundle.view, "unknown")} view: bundle ${bundleVersion ?? "(not reported)"} (commit ${text(bundle.commit, "unknown")}, built ${text(bundle.built_at, "unknown")}) from ${extension.path} [extension ${extension.version}, ${extension.mode}]; scistack-gui ${serverVersion ?? "(not reported)"} \u2014 ${verdict.kind}` + (verdict.kind === "skipped" ? ` (${verdict.reason})` : "");
  return {
    params: {
      ...bundle,
      extension_version: extension.version,
      extension_path: extension.path,
      extension_mode: extension.mode,
      verdict: verdict.kind,
      verdict_detail: verdict.kind === "mismatch" ? verdict.message : verdict.kind === "skipped" ? verdict.reason : ""
    },
    line,
    verdict
  };
}

// src/serverArgs.ts
function buildServerArgs({
  dbPath,
  schemaKeys,
  projectRoot,
  logFile
}) {
  const args = ["-m", "scistack_gui.server", "--db", dbPath];
  if (schemaKeys && schemaKeys.length > 0) {
    args.push("--schema-keys", declarationArg(schemaKeys));
  }
  if (projectRoot) {
    args.push("--project-root", projectRoot);
  }
  if (logFile) {
    args.push("--log-file", logFile);
  }
  return args;
}
function buildPlotOnlyServerArgs(options = {}) {
  const args = ["-m", "scistack_gui.server", "--plot-only"];
  if (options.logFile) {
    args.push("--log-file", options.logFile);
  }
  return args;
}

// src/startupDiagnostics.ts
var import_child_process2 = require("child_process");
var REQUIRED_MODULES = ["scistack_gui", "scidb", "scifor", "duckdb"];
var PROBE_SCRIPT = [
  "import json, sys",
  'info = {"executable": sys.executable, "version": sys.version.split()[0], "prefix": sys.prefix, "modules": {}}',
  "try:",
  "    import importlib.util as u",
  "except Exception:",
  "    u = None",
  `for name in (${REQUIRED_MODULES.map((m) => `"${m}"`).join(", ")}):`,
  "    entry = {}",
  "    try:",
  "        spec = u.find_spec(name) if u else None",
  "        if spec is None:",
  '            entry["found"] = False',
  "        else:",
  '            entry["found"] = True',
  '            entry["location"] = getattr(spec, "origin", None)',
  "    except Exception as e:",
  '        entry["found"] = False',
  '        entry["error"] = "%s: %s" % (type(e).__name__, e)',
  '    info["modules"][name] = entry',
  "print(json.dumps(info))"
].join("\n");
function probeInterpreter(pythonPath, timeoutMs = 1e4) {
  return new Promise((resolve3) => {
    let settled = false;
    const done = (probe) => {
      if (settled)
        return;
      settled = true;
      clearTimeout(timer);
      resolve3(probe);
    };
    let proc;
    try {
      proc = (0, import_child_process2.spawn)(pythonPath, ["-c", PROBE_SCRIPT], {
        stdio: ["ignore", "pipe", "pipe"]
      });
    } catch (err) {
      resolve3({ ok: false, spawnError: String(err) });
      return;
    }
    const timer = setTimeout(() => {
      proc.kill();
      done({ ok: false, spawnError: `probe timed out after ${timeoutMs}ms` });
    }, timeoutMs);
    let stdout = "";
    let stderr = "";
    proc.stdout?.on("data", (d) => stdout += d.toString());
    proc.stderr?.on("data", (d) => stderr += d.toString());
    proc.on("error", (err) => done({ ok: false, spawnError: err.message }));
    proc.on("close", () => {
      const parsed = parseProbeOutput(stdout);
      if (parsed) {
        done(parsed);
      } else {
        done({ ok: false, spawnError: "probe produced no JSON", raw: (stdout + stderr).trim() });
      }
    });
  });
}
function parseProbeOutput(stdout) {
  const lines = stdout.split("\n").map((l) => l.trim()).filter(Boolean);
  for (let i = lines.length - 1; i >= 0; i--) {
    if (!lines[i].startsWith("{"))
      continue;
    try {
      const info = JSON.parse(lines[i]);
      if (info.modules)
        return { ok: true, ...info };
    } catch {
    }
  }
  return null;
}
function missingModuleFromStderr(stderr) {
  const m = /No module named ['"]?([\w.]+)['"]?/.exec(stderr);
  return m ? m[1] : void 0;
}
function isUnrunnable(text2) {
  return /ENOENT|not found|cannot find the (file|path) specified|No such file or directory|Microsoft Store/i.test(
    text2
  );
}
function pipInstallCommand(pythonPath) {
  const quoted = /\s/.test(pythonPath) ? `"${pythonPath}"` : pythonPath;
  return `${quoted} -m pip install scistack-gui`;
}
function stderrTail(stderr, maxLines) {
  const lines = stderr.split("\n").map((l) => l.trimEnd()).filter((l) => l.trim());
  return lines.slice(-maxLines).join("\n");
}
function diagnoseStartupFailure(ctx) {
  const stderr = ctx.stderr ?? "";
  const probe = ctx.probe;
  const python = ctx.pythonPath;
  const runtimePath = probe?.executable && probe.executable !== python ? `${python} (resolved to ${probe.executable})` : python;
  const detailLines = [
    `Interpreter (configured): ${python}`
  ];
  if (ctx.interpreterSource)
    detailLines.push(`Interpreter source: ${ctx.interpreterSource}`);
  if (probe?.executable)
    detailLines.push(`Interpreter (sys.executable): ${probe.executable}`);
  if (probe?.prefix)
    detailLines.push(`Environment (sys.prefix): ${probe.prefix}`);
  if (probe?.version)
    detailLines.push(`Python version: ${probe.version}`);
  if (ctx.args)
    detailLines.push(`Command: ${python} ${ctx.args.join(" ")}`);
  if (ctx.exitCode !== void 0 && ctx.exitCode !== null) {
    detailLines.push(`Exit code: ${ctx.exitCode}`);
  }
  if (probe?.modules) {
    detailLines.push("Packages:");
    for (const name of REQUIRED_MODULES) {
      const mod = probe.modules[name];
      if (!mod)
        continue;
      const status = mod.found ? `found${mod.location ? ` at ${mod.location}` : ""}` : `NOT FOUND${mod.error ? ` (${mod.error})` : ""}`;
      detailLines.push(`  - ${name}: ${status}`);
    }
  }
  if (probe && !probe.ok && probe.spawnError) {
    detailLines.push(`Interpreter probe failed: ${probe.spawnError}`);
  }
  if (probe?.raw)
    detailLines.push(`Probe output: ${probe.raw}`);
  detailLines.push(`Failure: ${ctx.errorMessage}`);
  const tail = stderrTail(stderr, 20);
  if (tail)
    detailLines.push("Server stderr (tail):", tail);
  const detail = detailLines.join("\n");
  const finish = (kind, message, actions, installCommand) => ({ kind, message, detail, actions, installCommand });
  const unrunnable = isUnrunnable(ctx.errorMessage) || probe !== void 0 && !probe.ok && isUnrunnable(`${probe.spawnError ?? ""}
${probe.raw ?? ""}`);
  if (unrunnable) {
    return finish(
      "interpreter_missing",
      `SciStack: cannot run the Python interpreter "${python}". Set scistack.pythonPath, or pick an interpreter with the Python extension.`,
      ["selectInterpreter", "openSettings", "showOutput"]
    );
  }
  const stderrMissing = missingModuleFromStderr(stderr);
  const guiProbeMissing = probe?.modules?.scistack_gui?.found === false;
  if (guiProbeMissing || stderrMissing === "scistack_gui") {
    return finish(
      "package_missing",
      `SciStack: the Python environment "${runtimePath}" does not have scistack_gui installed. Install it there, or switch to the environment that has it.`,
      ["copyInstallCommand", "selectInterpreter", "showOutput"],
      pipInstallCommand(python)
    );
  }
  const depProbeMissing = REQUIRED_MODULES.filter(
    (m) => m !== "scistack_gui" && probe?.modules?.[m]?.found === false
  );
  const missingDep = depProbeMissing[0] ?? (stderrMissing && stderrMissing !== "scistack_gui" ? stderrMissing : void 0);
  if (missingDep) {
    return finish(
      "dependency_missing",
      `SciStack: the Python environment "${runtimePath}" has scistack_gui but is missing "${missingDep}", which the server imports at startup.`,
      ["copyInstallCommand", "selectInterpreter", "showOutput"],
      pipInstallCommand(python)
    );
  }
  if (/did not become ready/.test(ctx.errorMessage)) {
    return finish(
      "startup_timeout",
      `SciStack: the server on "${runtimePath}" started but never became ready. See the SciStack output for what it was doing.`,
      ["showOutput"]
    );
  }
  const excLine = /^\s*([\w.]*(?:Error|Exception|Exit|Interrupt)\b.*)$/m.exec(tail);
  if (excLine) {
    return finish(
      "server_error",
      `SciStack: the server on "${runtimePath}" crashed during startup \u2014 ${excLine[1].trim()}`,
      ["showOutput"]
    );
  }
  return finish(
    "unknown",
    `SciStack: the server on "${runtimePath}" failed to start \u2014 ${ctx.errorMessage}`,
    ["showOutput"]
  );
}

// src/ownWrites.ts
var ForeignWrites = class {
  /** The newest foreign revision the canvas has drawn, for logs and tests. */
  get lastDrawn() {
    return this.drawn;
  }
  /**
   * The canvas now shows everything up to `rev` (it was just loaded or
   * refreshed): later changes are compared against it.
   */
  noteDrawn(rev) {
    this.drawn = rev.foreign_revision ?? 0;
  }
  /** Whether a file change needs a canvas refresh, given the commit log now. */
  decide(rev) {
    const seen = rev.foreign_revision;
    const text2 = `revision=${rev.revision ?? "none"} (writer ${rev.writer ?? "?"}), foreign revision seen=${seen ?? "none"} (writer ${rev.foreign_writer ?? "?"}, pid ${rev.foreign_pid ?? "?"}), last drawn=${this.drawn ?? "none"}`;
    if (seen === null) {
      return { refresh: false, reason: `no write by another process in the commit log \u2014 ${text2}` };
    }
    if (this.drawn !== void 0 && seen <= this.drawn) {
      return { refresh: false, reason: `no new write by another process (own write) \u2014 ${text2}` };
    }
    this.drawn = seen;
    return { refresh: true, reason: `another process wrote \u2014 ${text2}` };
  }
};

// src/session.ts
var DB_WATCH_DEBOUNCE_MS = 2e3;
var PLOT_ONLY_LABEL = "plot-only";
var Session = class _Session {
  constructor(manager, id, dbPath, label, projectRoot, log, debugPort, python) {
    this.manager = manager;
    this.id = id;
    this.dbPath = dbPath;
    this.label = label;
    this.projectRoot = projectRoot;
    this.log = log;
    this.debugPort = debugPort;
    this.python = python;
    /**
     * The plot tabs opened from this session.
     *
     * Per session, not static: a `plot_save_complete` from one database
     * delivered into another database's tab would re-enable the wrong Save
     * button. That is the same failure `panelRegistry.ts` documents, one level
     * up — a registry with nothing to scope it to.
     */
    this.plots = new PanelRegistry();
    /** The newest revision another process wrote that the canvas has drawn,
     *  from the database's commit log, so the watcher skips this server's own
     *  writes (#23, G2). */
    this.foreignWrites = new ForeignWrites();
    this.disposed = false;
  }
  get isPlotOnly() {
    return this.dbPath === "";
  }
  /** Build a session around an already-ready server process. */
  static adopt(args) {
    return new _Session(
      args.manager,
      args.id,
      args.dbPath,
      args.label,
      args.projectRoot,
      args.log,
      args.debugPort,
      args.python
    );
  }
  /**
   * A panel's `report_client_build`: log which bundle it runs and where it
   * was loaded from, warn if it is from another release than this session's
   * server, and return the params to forward to Python for scistack.log.
   * Both panels call this; neither words the line or decides the verdict.
   */
  reportWebviewBuild(raw) {
    const report = prepareBuildReport(
      raw,
      this.manager.extensionIdentity(),
      this.python.serverVersion
    );
    this.log.appendLine(report.line);
    if (report.verdict.kind === "mismatch") {
      this.manager.warnStaleWebviewOnce(report.verdict.message);
    }
    return report.params;
  }
  /**
   * Deliver a push notification from this session's server to this
   * session's panels (the left panel's list included) — and to nothing else.
   */
  route(method, params) {
    const plotPanels = this.plots.send({ method, params });
    if (method.startsWith("plot_save_")) {
      this.log.appendLine(
        `[notify] ${method} (job=${params.job_id}) \u2192 ${plotPanels} plot panel(s)`
      );
    }
    relayNotice(this.id, method, params);
    if (!this.dagPanel)
      return;
    this.dagPanel.postMessage({ method, params });
    if (method === "run_start" && typeof params.run_id === "string") {
      this.dagPanel.matlabRuns.beginPythonRun(params.run_id);
    }
    if (method === "run_progress") {
      this.dagPanel.noteRunProgress(params);
    }
    if (method === "run_done") {
      this.dagPanel.stopDebugSession();
      this.failures().onRunDone(params);
      this.dagPanel.matlabRuns.end(
        params.run_id,
        params.refresh_follows === true
      );
    }
  }
  failures() {
    if (!this.failureReporter) {
      this.failureReporter = new FailureReporter(
        this.id,
        this.log,
        logPathFor(this.dbPath),
        (nodeId) => this.dagPanel?.postMessage({
          method: "show_failures",
          params: { node_id: nodeId ?? null }
        })
      );
    }
    return this.failureReporter;
  }
  /**
   * Watch this session's `.duckdb` for external writes (MATLAB, another
   * tool) and refresh the canvas when they settle.
   */
  startDbWatcher() {
    if (this.isPlotOnly)
      return;
    this.stopDbWatcher();
    const pattern = new vscode7.RelativePattern(
      path6.dirname(this.dbPath),
      path6.basename(this.dbPath) + "*"
    );
    this.watcher = vscode7.workspace.createFileSystemWatcher(pattern);
    const onChange = (uri) => this.onDbFileChanged(uri);
    this.watcher.onDidChange(onChange);
    this.watcher.onDidCreate(onChange);
    void this.noteDrawnRevision("session start");
  }
  onDbFileChanged(uri) {
    if (this.watchDebounce)
      clearTimeout(this.watchDebounce);
    if (!this.watchBurst)
      this.watchBurst = { count: 0, files: /* @__PURE__ */ new Set(), firstAt: Date.now() };
    this.watchBurst.count += 1;
    if (uri)
      this.watchBurst.files.add(path6.basename(uri.fsPath));
    this.watchDebounce = setTimeout(() => {
      this.watchDebounce = void 0;
      const burst = this.watchBurst;
      this.watchBurst = void 0;
      const burstText = burst ? ` [${burst.count} change event(s) to ${[...burst.files].join(", ") || "?"} over ${Date.now() - burst.firstAt} ms incl. ${DB_WATCH_DEBOUNCE_MS} ms debounce]` : "";
      if (!this.dagPanel)
        return;
      if (!this.dagPanel.matlabRuns.noteDbChange()) {
        if (!this.dagPanel.matlabRuns.isActive) {
          this.log.appendLine(
            "DuckDB file changed during this session's own Python run \u2014 skipping the watcher refresh; the run's dag_updated follows run_done" + burstText
          );
          return;
        }
        this.log.appendLine(
          "DuckDB file changed while MATLAB owns the database \u2014 deferring DAG refresh until the run finishes" + burstText
        );
        return;
      }
      void this.refreshIfForeignWrite(burstText);
    }, DB_WATCH_DEBOUNCE_MS);
  }
  /** Read the commit log; undefined (logged) when the server cannot. */
  async readDbRevision(why) {
    try {
      return await this.python.request("get_db_revision", {});
    } catch (err) {
      this.log.appendLine(`commit log unreadable (${why}): ${err instanceof Error ? err.message : err}`);
      return void 0;
    }
  }
  /** Refresh the canvas only when another process committed since the last draw (G2). */
  async refreshIfForeignWrite(burstText) {
    const rev = await this.readDbRevision("db watcher");
    if (this.disposed || !this.dagPanel)
      return;
    if (rev === void 0) {
      this.log.appendLine("DuckDB file changed, writer unknown \u2014 refreshing DAG" + burstText);
      this.dagPanel.postMessage({ method: "dag_updated", params: { source: "db_watcher" } });
      return;
    }
    const decision = this.foreignWrites.decide(rev);
    if (!decision.refresh) {
      this.log.appendLine(
        `DuckDB file changed: ${decision.reason} \u2014 skipping the watcher refresh` + burstText
      );
      return;
    }
    this.log.appendLine(`DuckDB file changed: ${decision.reason} \u2014 refreshing DAG` + burstText);
    this.dagPanel.postMessage({ method: "dag_updated", params: { source: "db_watcher" } });
  }
  /** The canvas now shows the database as it is: record the foreign revision it drew. */
  async noteDrawnRevision(why) {
    const rev = await this.readDbRevision(why);
    if (rev === void 0 || this.disposed)
      return;
    this.foreignWrites.noteDrawn(rev);
    this.log.appendLine(
      `commit log baseline (${why}): foreign revision drawn=${this.foreignWrites.lastDrawn}, latest revision=${rev.revision ?? "none"}`
    );
  }
  /** Emit the DAG refresh withheld while MATLAB owned the database. */
  flushDeferredDagRefresh() {
    if (!this.dagPanel)
      return;
    const deferred = this.dagPanel.matlabRuns.takeDeferredRefresh();
    if (deferred === "none")
      return;
    if (deferred === "send") {
      this.log.appendLine("MATLAB run finished \u2014 applying the deferred DAG refresh");
      this.dagPanel.postMessage({ method: "dag_updated", params: { source: "matlab_run_end" } });
    } else {
      this.log.appendLine("MATLAB run finished \u2014 the server's own refresh follows, sending no second one");
    }
    void this.noteDrawnRevision("MATLAB run end");
  }
  stopDbWatcher() {
    this.watcher?.dispose();
    this.watcher = void 0;
    if (this.watchDebounce)
      clearTimeout(this.watchDebounce);
    this.watchDebounce = void 0;
  }
  /**
   * Replace the server process, keeping the panels.
   *
   * Panels read `session.python` at call time rather than holding their own
   * reference, so nothing has to be "rebound" — the class of bug where a
   * plot tab kept writing to a destroyed stdin (ERR_STREAM_DESTROYED,
   * 2026-09-15) cannot arise.
   */
  adoptProcess(python) {
    this.python = python;
    this.dagPanel?.matlabRuns.clearPythonRuns();
    this.log.appendLine("server replaced \u2014 panels now talk to the new process");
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
  async stopProcess() {
    this.python.kill();
    await this.python.whenClosed();
  }
  /** Close everything this session owns. Idempotent. */
  dispose() {
    if (this.disposed)
      return;
    this.disposed = true;
    this.log.appendLine("session closing");
    this.stopDbWatcher();
    this.failureReporter?.dispose();
    this.closePlots();
    this.dagPanel?.dispose();
    this.python.kill();
    this.manager.forget(this);
  }
  closePlots() {
    for (const panel of this.plots.sinks()) {
      panel.close();
    }
  }
};
var SessionManager = class {
  constructor(context, channel) {
    this.context = context;
    this.channel = channel;
    this.registry = new SessionRegistry();
    this.changeHandlers = [];
    /** One version-mismatch warning per extension host, not one per session. */
    this.versionWarned = false;
    /** The same, for a webview bundle from another release (`webviewBuild.ts`). */
    this.webviewWarned = false;
  }
  /** Called whenever the set of sessions, or the active one, changes. */
  onDidChange(handler) {
    this.changeHandlers.push(handler);
  }
  announceChange() {
    for (const handler of this.changeHandlers)
      handler();
  }
  get size() {
    return this.registry.size;
  }
  /** The open databases — what every command acts on. */
  all() {
    return this.registry.all();
  }
  /**
   * Every live server, the database-less CSV one included. For diagnostics
   * and for anything that must not collide across processes (debugpy ports).
   */
  everything() {
    return this.plotOnly ? [...this.registry.all(), this.plotOnly] : this.registry.all();
  }
  get active() {
    return this.registry.active;
  }
  resolve(explicitId) {
    return this.registry.resolve(explicitId);
  }
  /**
   * Resolve a session for a command, logging which rule decided.
   *
   * "The command went to the other database" and "the command did nothing"
   * are indistinguishable from the outside, so the rule is always recorded.
   */
  resolveForCommand(command, explicitId) {
    const { session, source, detail } = this.registry.resolve(explicitId);
    this.channel.appendLine(`[session] ${command} \u2192 ${source}: ${detail}`);
    return session;
  }
  setActive(id) {
    if (this.registry.active?.id === id)
      return;
    this.registry.setActive(id);
    this.channel.appendLine(`[session] active: ${this.registry.active?.label ?? "(none)"}`);
    this.announceChange();
  }
  /** Remove a disposed session. Called by `Session.dispose`, not directly. */
  forget(session) {
    if (this.plotOnly === session)
      this.plotOnly = void 0;
    this.registry.remove(session.id);
    this.channel.appendLine(
      `[session] closed ${session.label} \u2014 ${this.registry.size} still open`
    );
    this.announceChange();
  }
  disposeAll() {
    for (const session of this.registry.all())
      session.dispose();
    this.plotOnly?.dispose();
  }
  /**
   * Open a database, or reveal the session that already has it open.
   *
   * DuckDB is single-writer: a second server on the same file would lose the
   * lock race and report it as a mysterious `DatabaseLockedError`, so the
   * answer to "open this again" is "here it is".
   */
  async open(dbPath, schemaKeys) {
    const id = sessionIdForDb(dbPath);
    const existing = this.registry.get(id);
    if (existing) {
      this.channel.appendLine(
        `[session] ${existing.label} is already open \u2014 revealing its tab`
      );
      existing.dagPanel?.reveal();
      this.setActive(existing.id);
      return existing;
    }
    const label = sessionLabel(dbPath);
    const log = prefixedLog(this.channel, label);
    const folders = (vscode7.workspace.workspaceFolders ?? []).map((f) => f.uri.fsPath);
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
        `  Project root: ${projectRoot ?? "(none \u2014 server will fall back, see above)"}`,
        ...schemaKeys ? [`  Schema keys: [${declarationText(schemaKeys)}] (new DB)`] : []
      ]
    });
    if (!python)
      return void 0;
    const session = Session.adopt({
      manager: this,
      id,
      dbPath,
      label,
      projectRoot,
      log,
      debugPort,
      python
    });
    this.registry.add(session);
    session.dagPanel = new DagPanel(this.context, session, log);
    session.dagPanel.onDidDispose(() => session.dispose());
    session.dagPanel.onDidChangeActive((active) => {
      if (active)
        this.setActive(session.id);
    });
    session.dagPanel.matlabRuns.onAllFinished(() => session.flushDeferredDagRefresh());
    python.onNotification((method, params) => session.route(method, params));
    session.startDbWatcher();
    this.channel.appendLine(
      `[session] opened ${label} (id=${id}, ${this.registry.size} open)`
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
  async openPlotOnly() {
    if (this.plotOnly)
      return this.plotOnly;
    const log = prefixedLog(this.channel, PLOT_ONLY_LABEL);
    const debugPort = this.allocateDebugPort();
    const python = await this.spawnReady(
      buildPlotOnlyServerArgs({ logFile: this.plotOnlyLogFile() }),
      {
        log,
        label: PLOT_ONLY_LABEL,
        debugPort,
        describe: ["  No database \u2014 CSV plotting only"]
      }
    );
    if (!python)
      return void 0;
    const session = Session.adopt({
      manager: this,
      id: PLOT_ONLY_LABEL,
      dbPath: "",
      label: PLOT_ONLY_LABEL,
      projectRoot: void 0,
      log,
      debugPort,
      python
    });
    this.plotOnly = session;
    python.onNotification((method, params) => session.route(method, params));
    this.channel.appendLine("[session] opened the plot-only server (no database)");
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
  plotOnlyLogFile() {
    const dir = this.context.logUri?.fsPath ?? this.context.globalStorageUri?.fsPath;
    return dir ? path6.join(dir, "scistack-plot-session.log") : void 0;
  }
  /** Restart a session's server in place, keeping its panels and tabs. */
  async restart(session) {
    await session.stopProcess();
    if (session.isPlotOnly) {
      const python2 = await this.spawnReady(
        buildPlotOnlyServerArgs({ logFile: this.plotOnlyLogFile() }),
        { log: session.log, label: session.label, debugPort: session.debugPort, describe: [] }
      );
      if (!python2)
        return this.reportDeadAfterRestart(session);
      session.adoptProcess(python2);
      python2.onNotification((method, params) => session.route(method, params));
      return true;
    }
    const args = buildServerArgs({
      dbPath: session.dbPath,
      projectRoot: session.projectRoot
    });
    const python = await this.spawnReady(args, {
      log: session.log,
      label: session.label,
      cwd: session.projectRoot,
      debugPort: session.debugPort,
      describe: [`  DB: ${session.dbPath}`]
    });
    if (!python)
      return this.reportDeadAfterRestart(session);
    session.adoptProcess(python);
    python.onNotification((method, params) => session.route(method, params));
    session.dagPanel?.reveal();
    session.dagPanel?.postMessage({ method: "dag_updated", params: { source: "server_restart" } });
    session.dagPanel?.postMessage({ method: "db_changed", params: {} });
    return true;
  }
  /**
   * The replacement server never started, and the old one is already
   * stopped. Say so: every later RPC from the still-open panels will fail,
   * and without this line that reads like a crash rather than a restart
   * that did not come back.
   */
  reportDeadAfterRestart(session) {
    const message = `SciStack: ${session.label} has no server after the restart. Close its tab and open the database again.`;
    session.log.appendLine(message);
    vscode7.window.showErrorMessage(message);
    return false;
  }
  /**
   * Spawn a server and wait for its `ready`, or report why it never came.
   *
   * Returns undefined on failure, having already told the user; the caller
   * simply does not create a session.
   */
  async spawnReady(args, opts) {
    const interpreter = await resolvePythonPath();
    if (!interpreter) {
      vscode7.window.showErrorMessage(
        "SciStack: Could not find a Python interpreter. Install the Python extension or set scistack.pythonPath in settings."
      );
      return void 0;
    }
    const { path: pythonPath, source: interpreterSource } = interpreter;
    opts.log.appendLine("Starting SciStack server...");
    opts.log.appendLine(`  Python: ${pythonPath} (from ${interpreterSource})`);
    for (const line of opts.describe)
      opts.log.appendLine(line);
    const python = new PythonProcess(pythonPath, args, opts.log, {
      cwd: opts.cwd,
      debugPort: opts.debugPort
    });
    const started = Date.now();
    const elapsed = () => `${((Date.now() - started) / 1e3).toFixed(1)}s`;
    let cancelled = false;
    try {
      const timeout = vscode7.workspace.getConfiguration("scistack").get("startupTimeoutMs", 6e4);
      const ready = await this.withStartupStatus(python, opts.label, () => {
        cancelled = true;
        opts.log.appendLine(`Startup cancelled by user after ${elapsed()}`);
        python.kill();
      }, () => python.waitForReady(timeout));
      opts.log.appendLine(
        `Server ready in ${elapsed()} \u2014 DB: ${ready.db_name}, schema: [${(ready.schema_keys ?? []).join(", ")}]`
      );
      this.reportVersionMismatch(opts.log, ready.version);
      return python;
    } catch (err) {
      python.kill();
      if (cancelled)
        return void 0;
      opts.log.appendLine(`Server failed to start after ${elapsed()}`);
      await reportStartupFailure(opts.log, this.channel, python, interpreterSource, err);
      return void 0;
    }
  }
  /**
   * Show a bottom-right "SciStack: starting <label>" notification while
   * `wait` runs, carrying the server's latest `progress` line and the
   * elapsed time (`startupStatus.ts` owns the text). It closes by itself
   * when `wait` settles, before any failure report is shown. Cancelling it
   * calls `onCancel`, which stops the server.
   */
  withStartupStatus(python, label, onCancel, wait) {
    return vscode7.window.withProgress(
      {
        location: vscode7.ProgressLocation.Notification,
        title: `SciStack: starting ${label}`,
        cancellable: true
      },
      async (progress, token) => {
        const started = Date.now();
        let last;
        let done = false;
        const show = () => {
          if (!done)
            progress.report({ message: startupStatusMessage(last, Date.now() - started) });
        };
        python.onProgress((message) => {
          last = message;
          show();
        });
        token.onCancellationRequested(onCancel);
        show();
        const ticker = setInterval(show, 1e3);
        try {
          return await wait();
        } finally {
          done = true;
          clearInterval(ticker);
        }
      }
    );
  }
  /**
   * Log both versions, and warn (once per extension host) when the installed
   * scistack-gui package is from a different release than this extension.
   */
  reportVersionMismatch(log, serverVersion) {
    const extensionVersion = this.context.extension.packageJSON.version;
    const verdict = checkServerVersion(extensionVersion, serverVersion);
    log.appendLine(
      `  Versions: extension ${extensionVersion}, scistack-gui ${serverVersion ?? "(not reported)"} \u2014 ${verdict.kind}${verdict.kind === "skipped" ? ` (${verdict.reason})` : ""}`
    );
    if (verdict.kind === "mismatch" && !this.versionWarned) {
      this.versionWarned = true;
      vscode7.window.showWarningMessage(verdict.message);
    }
  }
  /** The extension that is running — what loaded every panel's bundle. */
  extensionIdentity() {
    return {
      version: this.context.extension.packageJSON.version,
      path: this.context.extensionPath,
      mode: vscode7.ExtensionMode[this.context.extensionMode] ?? String(this.context.extensionMode)
    };
  }
  /**
   * Warn about a stale webview bundle once per extension host: every panel
   * of every session loads the same `dist/webview/`, so one warning says it.
   */
  warnStaleWebviewOnce(message) {
    if (this.webviewWarned)
      return;
    this.webviewWarned = true;
    vscode7.window.showWarningMessage(message);
  }
  /**
   * A debugpy port no other session is using.
   *
   * `debugpy.listen` on a port another server already holds fails, and the
   * server treats that as a warning — so with one fixed port the second
   * session silently has no debugger at all.
   */
  allocateDebugPort() {
    const cfg = vscode7.workspace.getConfiguration("scistack");
    if (!cfg.get("debug", false))
      return void 0;
    const base = cfg.get("debugPort", 5678);
    const taken = new Set(this.everything().map((s) => s.debugPort));
    for (let offset = 0; offset < 64; offset++) {
      if (!taken.has(base + offset))
        return base + offset;
    }
    return void 0;
  }
  /**
   * Warn when a database has no project folder to discover code from.
   *
   * With no `--project-root` the server falls back to the extension host's
   * working directory (`config.resolve_project_root` rule 3), which is
   * almost never where the user's code lives — so discovery comes back
   * empty and the canvas is unexplainedly bare.
   */
  warnIfNoProjectRoot(projectRoot, label) {
    if (projectRoot)
      return;
    const message = `SciStack: no folder is open in this window, so there is no project to discover pipeline code from for ${label}. Open your project folder and run "SciStack: Open Pipeline" again, or add paths from the Paths popup.`;
    this.channel.appendLine(message);
    if (warnedNoWorkspaceFolder)
      return;
    warnedNoWorkspaceFolder = true;
    vscode7.window.showWarningMessage(message);
  }
};
var warnedNoWorkspaceFolder = false;
async function resolvePythonPath() {
  const config = vscode7.workspace.getConfiguration("scistack");
  const configured = config.get("pythonPath");
  if (configured)
    return { path: configured, source: "scistack.pythonPath setting" };
  const pythonExt = vscode7.extensions.getExtension("ms-python.python");
  if (pythonExt) {
    if (!pythonExt.isActive)
      await pythonExt.activate();
    const api = pythonExt.exports;
    if (api?.environments?.getActiveEnvironmentPath) {
      const envPath = api.environments.getActiveEnvironmentPath();
      if (envPath?.path) {
        return { path: envPath.path, source: "active interpreter from the Python extension" };
      }
    }
  }
  return { path: "python3", source: "PATH fallback (no Python extension interpreter)" };
}
async function reportStartupFailure(log, channel, failed, interpreterSource, err) {
  const errorMessage = err instanceof Error ? err.message : String(err);
  log.appendLine(`Server failed to start: ${errorMessage}`);
  log.appendLine(`Probing interpreter ${failed.pythonPath}...`);
  await failed.whenClosed();
  const probe = await probeInterpreter(failed.pythonPath);
  const diagnosis = diagnoseStartupFailure({
    pythonPath: failed.pythonPath,
    interpreterSource,
    args: failed.args,
    errorMessage,
    stderr: failed.getStderr(),
    exitCode: failed.getExitCode(),
    probe
  });
  log.appendLine("");
  log.appendLine(`=== SciStack startup failure (${diagnosis.kind}) ===`);
  log.appendLine(diagnosis.detail);
  if (diagnosis.installCommand) {
    log.appendLine(`Install with: ${diagnosis.installCommand}`);
  }
  log.appendLine("=== end of startup failure report ===");
  await showDiagnosisMessage(diagnosis, channel);
}
var ACTION_LABELS = {
  showOutput: "Show Details",
  selectInterpreter: "Select Interpreter",
  openSettings: "Open Settings",
  copyInstallCommand: "Copy Install Command"
};
async function showDiagnosisMessage(diagnosis, channel) {
  const labels = diagnosis.actions.map((a) => ACTION_LABELS[a]);
  const picked = await vscode7.window.showErrorMessage(diagnosis.message, ...labels);
  if (!picked)
    return;
  const action = diagnosis.actions.find((a) => ACTION_LABELS[a] === picked);
  switch (action) {
    case "showOutput":
      channel.show(true);
      break;
    case "selectInterpreter":
      await vscode7.commands.executeCommand("python.setInterpreter");
      break;
    case "openSettings":
      await vscode7.commands.executeCommand(
        "workbench.action.openSettings",
        "scistack.pythonPath"
      );
      break;
    case "copyInstallCommand":
      if (diagnosis.installCommand) {
        await vscode7.env.clipboard.writeText(diagnosis.installCommand);
        vscode7.window.showInformationMessage(
          `SciStack: copied to clipboard \u2014 ${diagnosis.installCommand}`
        );
      }
      break;
  }
}

// src/bundleImport.ts
function runCli(pythonPath, args, cwd, log) {
  log.appendLine(`[bundle] ${pythonPath} ${args.join(" ")}`);
  return new Promise((resolve3, reject) => {
    const proc = (0, import_child_process3.spawn)(pythonPath, args, { cwd });
    let stdout = "";
    proc.stdout.on("data", (d) => stdout += d.toString());
    proc.stderr.on("data", (d) => log.append(d.toString()));
    proc.on("error", reject);
    proc.on("close", (code) => {
      log.appendLine(`[bundle] exited with code ${code}`);
      resolve3(stdout);
    });
  });
}
var DROP = "(drop it \u2014 no counterpart in my schema)";
var KEEP_ROOT = "Use the folder already set on this computer";
var CHOOSE_ROOT = "Choose my folder\u2026";
var LATER_ROOT = "Decide later (in the PathInput's settings)";
async function importProjectBundle(log, openProject) {
  const picked = await vscode8.window.showOpenDialog({
    canSelectFiles: true,
    canSelectMany: false,
    filters: { "SciStack project": [PROJECT_BUNDLE_EXTENSION.slice(1)] },
    title: "New project from a SciStack bundle"
  });
  if (!picked || picked.length === 0)
    return;
  const bundle = picked[0].fsPath;
  const interpreter = await resolvePythonPath();
  if (!interpreter) {
    vscode8.window.showErrorMessage("SciStack: no Python interpreter found (set scistack.pythonPath).");
    return;
  }
  const python = interpreter.path;
  log.appendLine(`[bundle] import ${bundle} with ${python} (${interpreter.source})`);
  const infoAnswer = parseCliJson(
    await runCli(python, buildInfoArgs(bundle), void 0, log)
  );
  if (!infoAnswer.ok) {
    vscode8.window.showErrorMessage(`SciStack: cannot read ${path7.basename(bundle)}: ${infoAnswer.error}`);
    return;
  }
  const info = infoAnswer.info;
  const parent = await vscode8.window.showOpenDialog({
    canSelectFiles: false,
    canSelectFolders: true,
    canSelectMany: false,
    openLabel: "Create the project in here",
    title: `Where should the new project "${info.package ?? "project"}" go?`,
    defaultUri: vscode8.workspace.workspaceFolders?.[0]?.uri
  });
  if (!parent || parent.length === 0)
    return;
  const folderName = await vscode8.window.showInputBox({
    prompt: "New project folder name (must not hold a project yet)",
    value: info.package ?? path7.basename(bundle, PROJECT_BUNDLE_EXTENSION),
    validateInput: (v) => v.trim() && !/[\\/]/.test(v) ? null : "A folder name, without separators"
  });
  if (!folderName)
    return;
  const into = path7.join(parent[0].fsPath, folderName.trim());
  const exporterBranches = info.schema_branches ?? [info.schema_keys];
  const schemaInput = await vscode8.window.showInputBox({
    prompt: "Your schema keys, top-down; a semicolon starts another branch (the exporter's are suggested)",
    value: formatSchemaText(exporterBranches),
    validateInput: (v) => {
      const parsed = parseSchemaText(v);
      if (parsed.error)
        return parsed.error;
      return { message: describeSchema(parsed.branches), severity: vscode8.InputBoxValidationSeverity.Info };
    }
  });
  if (schemaInput === void 0)
    return;
  const schemaBranches = parseSchemaText(schemaInput).branches;
  const schema = flatKeys(schemaBranches);
  const keyMap = {};
  const free = schema.filter((k) => !info.schema_keys.includes(k));
  for (const key of keysNeedingAChoice(info.schema_keys, schema)) {
    const choice = await vscode8.window.showQuickPick([...free, DROP], {
      title: `The exporter's key "${key}" is not in your schema`,
      placeHolder: `Which of your keys is "${key}"?`
    });
    if (choice === void 0)
      return;
    if (choice === DROP)
      keyMap[key] = null;
    else {
      keyMap[key] = choice;
      free.splice(free.indexOf(choice), 1);
    }
  }
  const pathRoots = {};
  for (const root of info.roots) {
    const choices = root.here ? [KEEP_ROOT, CHOOSE_ROOT] : [CHOOSE_ROOT, LATER_ROOT];
    const choice = await vscode8.window.showQuickPick(choices, {
      title: `Where is the data folder "${root.name}" on this computer?`,
      placeHolder: dataFolderHint(root)
    });
    if (choice === void 0)
      return;
    if (choice !== CHOOSE_ROOT)
      continue;
    const folder = await vscode8.window.showOpenDialog({
      canSelectFiles: false,
      canSelectFolders: true,
      canSelectMany: false,
      title: `Your folder for ${root.path_inputs.join(", ")} (${root.templates.join(" | ")})`
    });
    if (folder && folder.length > 0)
      pathRoots[root.name] = folder[0].fsPath;
  }
  let importHistory = false;
  if (info.has_history) {
    const choice = await vscode8.window.showQuickPick(
      [
        { label: "Import history", detail: "Loaded live when the bundle carries its data and the schema is kept; otherwise kept as files in .scistack/imported/run-history/", yes: true },
        { label: "Skip history", detail: "The new database holds only your own results", yes: false }
      ],
      { title: `History (${info.has_data ? "with" : "without"} data)` }
    );
    if (choice === void 0)
      return;
    importHistory = choice.yes;
  }
  let valueRules;
  if (asksAboutValueRules(info, importHistory, schema)) {
    const choice = await vscode8.window.showQuickPick(
      [
        { label: "Same data", detail: "Apply all its rules, including marks, exclusions and declared values at specific subjects or sessions", yes: true },
        { label: "Other data", detail: "Apply only the rules about keys (key types, shared / per parent); the rest stay in the imported run history, unapplied", yes: false }
      ],
      { title: "Will this project run on the same data as the exporter's?" }
    );
    if (choice === void 0)
      return;
    valueRules = choice.yes;
  }
  const sameSchema = formatSchemaText(schemaBranches) === formatSchemaText(exporterBranches);
  const args = buildImportArgs({
    bundle,
    into,
    schema: sameSchema ? void 0 : declarationOf(schemaBranches),
    keyMap,
    pathRoots,
    importHistory,
    valueRules
  });
  const answer = await vscode8.window.withProgress(
    { location: vscode8.ProgressLocation.Notification, title: `Importing ${path7.basename(bundle)}\u2026` },
    async () => parseCliJson(await runCli(python, args, void 0, log))
  );
  if (!answer.ok) {
    vscode8.window.showErrorMessage(`SciStack import failed: ${answer.error}`);
    return;
  }
  const report = answer.report;
  const doc = await vscode8.workspace.openTextDocument({
    language: "markdown",
    content: formatImportReport(report)
  });
  await vscode8.window.showTextDocument(doc, { preview: false });
  const INSTALL = "Trust, Install and Open";
  const OPEN = "Trust and Open";
  const open = await vscode8.window.showWarningMessage(
    `Imported "${report.package}" into ${report.root}. Opening it loads the bundle's code, which runs its Python module-level code. Installing what it needs runs those packages' code too (only missing packages; on any conflict nothing is installed). Only continue if you trust it.`,
    { modal: true },
    INSTALL,
    OPEN
  );
  if (open !== INSTALL && open !== OPEN)
    return;
  if (open === INSTALL) {
    const answer2 = await vscode8.window.withProgress(
      { location: vscode8.ProgressLocation.Notification, title: `Installing what ${report.package} needs\u2026` },
      async () => parseCliJson(
        await runCli(python, buildInstallArgs(report.root), void 0, log)
      )
    );
    if (!answer2.ok) {
      vscode8.window.showWarningMessage(`SciStack: install did not run: ${answer2.error}`);
    } else {
      const msg = describeInstall(answer2.install);
      if (answer2.install.status === "installed" || answer2.install.status === "nothing") {
        vscode8.window.showInformationMessage(`SciStack: ${msg}`);
      } else {
        vscode8.window.showWarningMessage(`SciStack: ${msg}`);
      }
    }
  }
  const folders = vscode8.workspace.workspaceFolders ?? [];
  if (!folders.some((f) => path7.resolve(f.uri.fsPath) === path7.resolve(report.root))) {
    vscode8.workspace.updateWorkspaceFolders(folders.length, 0, { uri: vscode8.Uri.file(report.root) });
    log.appendLine(`[bundle] added ${report.root} to the workspace`);
  }
  await openProject(report.db_path);
}

// src/plotPanel.ts
var path8 = __toESM(require("path"));
var vscode9 = __toESM(require("vscode"));
var PlotPanel = class _PlotPanel {
  constructor(context, session, target, column) {
    this.context = context;
    this.session = session;
    this.target = target;
    this.disposables = [];
    this.unregister = () => {
    };
    this.unregisterTheme = () => {
    };
    this.panel = vscode9.window.createWebviewPanel(
      "scistack.plot",
      this.title(),
      // The pipeline's own group: a sibling tab at full width, not a split.
      { viewColumn: column, preserveFocus: false },
      {
        enableScripts: true,
        // Plot state (spec, role assignments) is expensive to rebuild and has
        // no persistence of its own, so keep the webview alive when the tab is
        // in the background.
        retainContextWhenHidden: true,
        localResourceRoots: [
          vscode9.Uri.file(path8.join(context.extensionPath, "dist", "webview"))
        ]
      }
    );
    this.panel.webview.html = this.getHtml();
    this.unregister = this.session.plots.add(this);
    this.unregisterTheme = plotThemeHost(context.globalState).add(this);
    this.panel.onDidChangeViewState(
      (e) => {
        if (e.webviewPanel.active)
          this.session.manager.setActive(this.session.id);
      },
      void 0,
      this.disposables
    );
    this.panel.webview.onDidReceiveMessage(
      async (msg) => {
        const method = msg.method;
        if (method === "report_client_build") {
          msg = { ...msg, params: this.session.reportWebviewBuild(msg.params) };
        }
        if (method === "set_plot_theme") {
          await answerSetPlotTheme(
            plotThemeHost(this.context.globalState),
            msg,
            this,
            this.session.log
          );
          return;
        }
        if (method === "reveal_in_editor") {
          const result = await revealInEditor(
            msg.params ?? {},
            this.session.log
          );
          this.panel.webview.postMessage({ id: msg.id, result });
          return;
        }
        if (method === "show_warning") {
          const message = String(msg.params?.message ?? "");
          this.session.log.appendLine(`[plot] show_warning: ${message}`);
          void vscode9.window.showWarningMessage(`SciStack: ${message}`);
          this.panel.webview.postMessage({ id: msg.id, result: { shown: true } });
          return;
        }
        if (method === "pick_save_path") {
          try {
            const params = msg.params ?? {};
            const folder = vscode9.workspace.workspaceFolders?.[0]?.uri;
            const uri = await vscode9.window.showSaveDialog({
              defaultUri: folder ? vscode9.Uri.joinPath(folder, params.defaultName ?? "figure.png") : void 0,
              // The panel sends the ONE format its dropdown selected, so the
              // dialog cannot offer a second answer to a question already
              // asked — the backend honours the dropdown either way.
              filters: { [params.filterName ?? "Images"]: params.formats ?? ["png"] }
            });
            this.panel.webview.postMessage({
              id: msg.id,
              result: { path: uri?.fsPath ?? null }
            });
          } catch (err) {
            this.panel.webview.postMessage({
              id: msg.id,
              error: { message: String(err) }
            });
          }
          return;
        }
        if (method === "open_stat_panel") {
          const params = msg.params ?? {};
          await vscode9.commands.executeCommand("scistack.openPlotPanel", {
            view: "stat",
            variable: params.variable ?? this.target.variable,
            seed: params.seed,
            linkedPlot: params.linkedPlot ?? void 0,
            statsId: params.statsId,
            from: params.from ?? "plot-studio",
            csvPath: this.target.csvPath,
            sessionId: this.session.id
          });
          this.panel.webview.postMessage({ id: msg.id, result: { ok: true } });
          return;
        }
        if (method === "open_plot_panel") {
          await vscode9.commands.executeCommand("scistack.openPlotPanel", {
            ...msg.params ?? {},
            sessionId: this.session.id
          });
          this.panel.webview.postMessage({ id: msg.id, result: { ok: true } });
          return;
        }
        if (method === "broadcast_panels") {
          const params = msg.params ?? {};
          const delivered = params.method ? this.session.plots.send({ method: params.method, params: params.params ?? {} }) : 0;
          this.session.log.appendLine(`plot panel: broadcast ${params.method} to ${delivered} tab(s)`);
          this.panel.webview.postMessage({ id: msg.id, result: { delivered } });
          return;
        }
        if (method === "pick_save_folder") {
          try {
            const uris = await vscode9.window.showOpenDialog({
              canSelectFiles: false,
              canSelectFolders: true,
              canSelectMany: false,
              defaultUri: vscode9.workspace.workspaceFolders?.[0]?.uri,
              openLabel: "Save figures here"
            });
            this.panel.webview.postMessage({
              id: msg.id,
              result: { path: uris?.[0]?.fsPath ?? null }
            });
          } catch (err) {
            this.panel.webview.postMessage({
              id: msg.id,
              error: { message: String(err) }
            });
          }
          return;
        }
        try {
          const result = await this.session.python.request(
            method,
            msg.params ?? {}
          );
          this.panel.webview.postMessage({ id: msg.id, result });
        } catch (err) {
          this.session.log.appendLine(`plot panel: ${method} failed \u2014 ${err}`);
          this.panel.webview.postMessage({
            id: msg.id,
            error: { message: String(err) }
          });
        }
      },
      void 0,
      this.disposables
    );
    this.panel.onDidDispose(() => this.dispose(), void 0, this.disposables);
  }
  static show(context, session, target, options = {}) {
    return new _PlotPanel(
      context,
      session,
      target,
      // This session's pipeline group, so the figure is a sibling tab of the
      // canvas it came from rather than a split the user did not ask for.
      options.column ?? session.dagPanel?.viewColumn ?? vscode9.ViewColumn.One
    );
  }
  /** Post a message into this panel's webview (the `MessageSink` contract). */
  postMessage(msg) {
    this.panel.webview.postMessage(msg);
  }
  /**
   * Close this tab. Called when its session closes: a plot tab cannot
   * outlive the server it sends every `plot_*` RPC to.
   */
  close() {
    this.panel.dispose();
  }
  /**
   * The tab title. It names the database as well as the variable: with plot
   * tabs open across two databases, "Plot — StepLength" twice over says
   * nothing about which is which.
   */
  title() {
    if (this.target.view === "stat") {
      const what = this.target.variable ? `Stats \u2014 ${this.target.variable}` : "Stats";
      return this.session.isPlotOnly ? what : `${what} \xB7 ${this.session.label}`;
    }
    if (this.target.csvPath)
      return `Plot \u2014 ${path8.basename(this.target.csvPath)}`;
    const variable = this.target.plotFunction ? `Plot \u2014 ${this.target.plotFunction}` : this.target.variable ? `Plot \u2014 ${this.target.variable}` : "Plot";
    return this.session.isPlotOnly ? variable : `${variable} \xB7 ${this.session.label}`;
  }
  dispose() {
    this.unregister();
    this.unregisterTheme();
    while (this.disposables.length)
      this.disposables.pop()?.dispose();
  }
  getHtml() {
    const webviewDir = path8.join(this.context.extensionPath, "dist", "webview");
    const webview = this.panel.webview;
    const scriptUri = webview.asWebviewUri(
      vscode9.Uri.file(path8.join(webviewDir, "index.js"))
    );
    const styleUri = webview.asWebviewUri(
      vscode9.Uri.file(path8.join(webviewDir, "index.css"))
    );
    const nonce = getNonce3();
    const target = JSON.stringify({
      view: this.target.view ?? "plot",
      statsId: this.target.statsId ?? null,
      seed: this.target.seed ?? null,
      linkedPlot: this.target.linkedPlot ?? null,
      variable: this.target.variable ?? null,
      csvPath: this.target.csvPath ?? null,
      location: this.target.location ?? null,
      figureAt: this.target.figureAt ?? null,
      plotNode: this.target.plotNode ?? null,
      from: this.target.from ?? null,
      statNode: this.target.statNode ?? null
    });
    const session = JSON.stringify({
      id: this.session.id,
      dbName: this.session.isPlotOnly ? null : this.session.label,
      dbPath: this.session.dbPath || null
    });
    return `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <meta http-equiv="Content-Security-Policy"
        content="${webviewCsp(webview.cspSource, nonce)}" />
  <link rel="stylesheet" href="${styleUri}" />
  <title>${this.title()}</title>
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
  <script nonce="${nonce}">window.__SCISTACK_VIEW__ = ${target};</script>
  <script nonce="${nonce}">window.__SCISTACK_SESSION__ = ${session};</script>
  <script nonce="${nonce}">${plotThemeHost(this.context.globalState).initScript()}</script>
  <script nonce="${nonce}" src="${scriptUri}"></script>
</body>
</html>`;
  }
};
function getNonce3() {
  const chars = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
  let text2 = "";
  for (let i = 0; i < 32; i++) {
    text2 += chars.charAt(Math.floor(Math.random() * chars.length));
  }
  return text2;
}

// src/extension.ts
var sessions;
var outputChannel;
var statusItem = null;
function activate(context) {
  outputChannel = vscode10.window.createOutputChannel("SciStack");
  sessions = new SessionManager(context, outputChannel);
  sessions.onDidChange(updateStatusBar);
  const me = sessions.extensionIdentity();
  outputChannel.appendLine(`SciStack extension ${me.version} (${me.mode}) loaded from ${me.path}`);
  const openPipeline = vscode10.commands.registerCommand(
    "scistack.openPipeline",
    async () => {
      const dbChoice = await vscode10.window.showQuickPick(
        ["Open existing database", "Create new database"],
        { placeHolder: "SciStack: Open or create a .duckdb file?" }
      );
      if (!dbChoice)
        return;
      let dbPath;
      let schemaKeys;
      if (dbChoice === "Open existing database") {
        const dbUris = await vscode10.window.showOpenDialog({
          canSelectFiles: true,
          canSelectFolders: false,
          canSelectMany: false,
          filters: { "DuckDB Database": ["duckdb"] },
          title: "Select SciStack Database",
          defaultUri: vscode10.workspace.workspaceFolders?.[0]?.uri
        });
        if (!dbUris || dbUris.length === 0)
          return;
        dbPath = dbUris[0].fsPath;
      } else {
        const folderUris = await vscode10.window.showOpenDialog({
          canSelectFiles: false,
          canSelectFolders: true,
          canSelectMany: false,
          title: "Select folder for new SciStack database",
          openLabel: "Select Folder",
          defaultUri: vscode10.workspace.workspaceFolders?.[0]?.uri
        });
        if (!folderUris || folderUris.length === 0)
          return;
        const folderPath = folderUris[0].fsPath;
        const nameInput = await vscode10.window.showInputBox({
          prompt: "Database filename",
          placeHolder: "e.g. my_pipeline.duckdb",
          validateInput: (v) => {
            const trimmed = v.trim();
            if (!trimmed)
              return "Provide a filename";
            if (trimmed.includes("/") || trimmed.includes("\\")) {
              return "Filename must not contain path separators";
            }
            return null;
          }
        });
        if (!nameInput)
          return;
        const fileName = nameInput.trim().endsWith(".duckdb") ? nameInput.trim() : `${nameInput.trim()}.duckdb`;
        dbPath = path9.join(folderPath, fileName);
        const keysInput = await vscode10.window.showInputBox({
          prompt: "Schema keys (comma-separated, top-down; a semicolon starts another branch)",
          placeHolder: "e.g. subject, session   or   brand, category, item; brand, location, person",
          // The rules are scifor's SchemaTree.from_paths; the live line shows
          // the mistake (a key with two parents) or the branches it read.
          validateInput: (v) => {
            const parsed = parseSchemaText(v);
            if (parsed.error)
              return parsed.error;
            return { message: describeSchema(parsed.branches), severity: vscode10.InputBoxValidationSeverity.Info };
          }
        });
        if (!keysInput)
          return;
        schemaKeys = declarationOf(parseSchemaText(keysInput).branches);
      }
      await sessions.open(dbPath, schemaKeys);
      updateStatusBar();
    }
  );
  const restartPython = vscode10.commands.registerCommand(
    "scistack.restartPython",
    async () => {
      const session = sessions.resolveForCommand("restartPython");
      if (!session) {
        vscode10.window.showWarningMessage(
          'SciStack: No pipeline has been opened yet \u2014 run "SciStack: Open Pipeline" first.'
        );
        return;
      }
      outputChannel.appendLine(`Restarting the Python process for ${session.label}...`);
      const ok = await sessions.restart(session);
      if (ok) {
        vscode10.window.showInformationMessage(
          `SciStack: Python process restarted for ${session.label}.`
        );
      }
    }
  );
  const switchSession = vscode10.commands.registerCommand(
    "scistack.switchSession",
    async () => {
      const open = sessions.all();
      if (open.length === 0) {
        vscode10.window.showInformationMessage(
          'SciStack: no database is open \u2014 run "SciStack: Open Pipeline".'
        );
        return;
      }
      const active = sessions.active;
      const picked = await vscode10.window.showQuickPick(
        open.map((s) => ({
          label: s === active ? `$(check) ${s.label}` : s.label,
          description: s.dbPath,
          detail: `project: ${s.projectRoot ?? "(none)"}`,
          session: s
        })),
        { placeHolder: "Switch to which SciStack database?" }
      );
      if (!picked)
        return;
      picked.session.dagPanel?.reveal();
      sessions.setActive(picked.session.id);
    }
  );
  const showSessions = vscode10.commands.registerCommand(
    "scistack.showSessions",
    () => {
      outputChannel.appendLine("");
      outputChannel.appendLine(
        `=== SciStack sessions (${sessions.size} database, ${sessions.everything().length - sessions.size} plot-only) ===`
      );
      const active = sessions.active;
      for (const s of sessions.everything()) {
        outputChannel.appendLine(
          `${s === active ? "*" : " "} ${s.label}  db=${s.dbPath || "(none \u2014 plot only)"}  project=${s.projectRoot ?? "(none)"}  debugPort=${s.debugPort ?? "(off)"}  canvas=${s.dagPanel ? "open" : "none"}  plotTabs=${s.plots.size}`
        );
      }
      outputChannel.appendLine("=== end of session list ===");
      outputChannel.show(true);
    }
  );
  const showMatlabRuns = vscode10.commands.registerCommand(
    "scistack.showMatlabRuns",
    async () => {
      const session = sessions.resolveForCommand("showMatlabRuns");
      if (!session) {
        vscode10.window.showInformationMessage(
          "SciStack: no database is open."
        );
        return;
      }
      try {
        const result = await session.python.request(
          "get_matlab_run_state",
          {}
        );
        outputChannel.appendLine("");
        outputChannel.appendLine(
          `=== MATLAB runs being watched by ${session.label} (${result.runs.length}) ===`
        );
        if (result.runs.length === 0) {
          outputChannel.appendLine("  (none \u2014 no terminal-dispatched run is in flight)");
        }
        for (const run of result.runs) {
          outputChannel.appendLine(`  ${JSON.stringify(run)}`);
        }
        outputChannel.appendLine("=== end of MATLAB run state ===");
        outputChannel.show(true);
      } catch (err) {
        vscode10.window.showErrorMessage(`SciStack: could not read MATLAB run state \u2014 ${err}`);
      }
    }
  );
  const openPlotPanel = vscode10.commands.registerCommand(
    "scistack.openPlotPanel",
    async (target = {}) => {
      const session = await sessionForPlot(target);
      if (!session)
        return;
      session.log.appendLine(
        `[Studio] open kind=${target.view ?? "plot"} from=${target.from ?? "unknown"} variable=${target.variable ?? target.plotFunction ?? target.statNode ?? (target.csvPath ? path9.basename(target.csvPath) : "-")}`
      );
      PlotPanel.show(context, session, target);
    }
  );
  const plotVariable = vscode10.commands.registerCommand(
    "scistack.plotVariable",
    async () => {
      const variable = await vscode10.window.showInputBox({
        prompt: "Variable type to plot",
        placeHolder: "e.g. StepLength"
      });
      if (!variable)
        return;
      await vscode10.commands.executeCommand("scistack.openPlotPanel", {
        variable: variable.trim(),
        from: "palette"
      });
    }
  );
  const summarizeVariable = vscode10.commands.registerCommand(
    "scistack.summarizeVariable",
    async () => {
      const variable = await vscode10.window.showInputBox({
        prompt: "Variable type to summarize",
        placeHolder: "e.g. StepLength"
      });
      if (!variable)
        return;
      await vscode10.commands.executeCommand("scistack.openPlotPanel", {
        view: "stat",
        variable: variable.trim(),
        from: "palette"
      });
    }
  );
  const importBundle = vscode10.commands.registerCommand(
    "scistack.importProjectBundle",
    async () => {
      await importProjectBundle(outputChannel, async (dbPath) => {
        await sessions.open(dbPath);
        updateStatusBar();
      });
    }
  );
  const plotCsv = vscode10.commands.registerCommand(
    "scistack.plotCsv",
    async (uri) => {
      const target = uri?.fsPath ?? (await vscode10.window.showOpenDialog({
        canSelectMany: false,
        filters: { "CSV files": ["csv"] }
      }))?.[0]?.fsPath;
      if (!target)
        return;
      await vscode10.commands.executeCommand("scistack.openPlotPanel", {
        csvPath: target,
        from: "csv"
      });
    }
  );
  const sideView = vscode10.window.registerWebviewViewProvider(
    SIDE_VIEW_ID,
    new SidePanelProvider(context, sessions, outputChannel),
    { webviewOptions: { retainContextWhenHidden: true } }
  );
  const revealStep = vscode10.commands.registerCommand(
    "scistack.revealStep",
    (sessionId, nodeId, variables, states) => {
      const session = sessions.resolveForCommand("revealStep", sessionId);
      if (!session?.dagPanel) {
        outputChannel.appendLine(`[side] revealStep: no canvas open for ${sessionId ?? "(active)"}`);
        return;
      }
      session.dagPanel.reveal();
      session.dagPanel.postMessage({
        method: "reveal_step",
        params: { node_id: nodeId ?? null, variables: variables ?? [], states: states ?? [] }
      });
      outputChannel.appendLine(`[side] revealStep ${nodeId} \u2192 data view (${(states ?? []).join(",") || "all"})`);
    }
  );
  const cleanUpOutdated = vscode10.commands.registerCommand(
    "scistack.cleanUpOutdated",
    (item) => {
      const session = sessions.resolveForCommand("cleanUpOutdated", item?.sessionId);
      if (!session?.dagPanel)
        return;
      session.dagPanel.reveal();
      session.dagPanel.postMessage({ method: "open_data_view", params: { cleanup: true } });
    }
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
async function sessionForPlot(target) {
  if (target.csvPath && !target.sessionId) {
    return sessions.openPlotOnly();
  }
  const session = sessions.resolveForCommand("openPlotPanel", target.sessionId);
  if (!session) {
    vscode10.window.showWarningMessage(
      "SciStack: Open a pipeline first \u2014 plotting a variable needs its database."
    );
    return void 0;
  }
  return session;
}
function updateStatusBar() {
  const active = sessions.active ?? sessions.all()[0];
  if (!active) {
    statusItem?.dispose();
    statusItem = null;
    return;
  }
  if (!statusItem) {
    statusItem = vscode10.window.createStatusBarItem(vscode10.StatusBarAlignment.Left, 100);
    statusItem.command = "scistack.switchSession";
  }
  const others = sessions.size - 1;
  statusItem.text = `$(database) SciStack: ${active.label}` + (others > 0 ? ` (+${others})` : "");
  statusItem.tooltip = others > 0 ? `${active.dbPath}
Click to switch between ${others + 1} open databases` : active.dbPath;
  statusItem.show();
}
function deactivate() {
  sessions?.disposeAll();
  statusItem?.dispose();
  statusItem = null;
}
// Annotate the CommonJS export names for ESM import in node:
0 && (module.exports = {
  activate,
  deactivate
});
//# sourceMappingURL=extension.js.map
