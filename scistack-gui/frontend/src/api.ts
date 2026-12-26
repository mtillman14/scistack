/**
 * Backend communication layer.
 *
 * In VS Code Webview mode: uses postMessage to the extension host.
 * In standalone mode (FastAPI): uses fetch() to localhost.
 *
 * Components import `callBackend` and don't need to know which mode is active.
 */

import { askText } from './components/dialogs'
import { WebviewRpc } from './webviewRpc';
import { RequestCoalescer } from './requestCoalescer';
import { UndoStack, taskChange, type Change } from './undo';
import type { ApiParams } from './generated/api-types';

// Detect VS Code Webview environment
const isVSCode = typeof acquireVsCodeApi === 'function';
const vscode = isVSCode ? acquireVsCodeApi() : null;

/** Webview requests awaiting the extension's reply. No timer: see webviewRpc.ts. */
const rpc = vscode ? new WebviewRpc((msg) => vscode.postMessage(msg)) : null;

// In VS Code mode, listen for messages from the extension host
if (isVSCode) {
  window.addEventListener('message', (event: MessageEvent) => {
    const msg = event.data;

    // Response to a request (has id)
    if (msg.id !== undefined && msg.id !== null) {
      rpc?.handleResponse(msg);
      return;
    }

    // Notification (no id) — dispatched via notificationHandlers
    if (msg.method) {
      noteServerMessage(msg);
      _notificationHandlers.forEach(h => h(msg));
    }
  });
}

// Notification handlers (replaces useWebSocket in VS Code mode)
type MessageHandler = (msg: Record<string, unknown>) => void;
const _notificationHandlers = new Set<MessageHandler>();

/** True when running inside the VS Code extension's webview. */
export const isVSCodeMode = isVSCode;

/**
 * Open a web page in the user's browser. A VS Code webview cannot open tabs,
 * so the extension host does it (`open_external`, dagPanel.ts); the standalone
 * browser build just opens a new tab.
 */
export async function openExternalUrl(url: string): Promise<void> {
  if (vscode) {
    await callVSCode('open_external', { url });
    return;
  }
  // 'noopener' makes window.open return null even on success, so there is no
  // "did it open" to report — only that it was asked.
  window.open(url, '_blank', 'noopener');
  console.info('[SciStack] open_external (browser)', { length: url.length });
}

/**
 * Ask where to save a file. VS Code shows the host's save dialog
 * (`pick_save_path`); the browser build cannot, so the user types an
 * absolute path. null = cancelled.
 */
export async function pickSavePath(opts: {
  defaultName: string;
  formats: string[];
  filterName: string;
  prompt: string;
}): Promise<string | null> {
  if (vscode) {
    const picked = await callVSCode('pick_save_path', {
      defaultName: opts.defaultName,
      formats: opts.formats,
      filterName: opts.filterName,
    });
    return (picked as { path: string | null }).path;
  }
  return askText(opts.prompt, opts.defaultName);
}

/**
 * Ask for an existing file, or (folders: true) a folder. VS Code shows the
 * host's open dialog (`pick_open_path`, dagPanel.ts); the browser build
 * cannot, so the user types an absolute path. null = cancelled.
 */
export async function pickOpenPath(opts: {
  folders?: boolean;
  formats?: string[];
  filterName?: string;
  title: string;
  openLabel?: string;
  defaultPath?: string;
}): Promise<string | null> {
  if (vscode) {
    const picked = await callVSCode('pick_open_path', opts);
    return (picked as { path: string | null }).path;
  }
  return askText(`${opts.title} (absolute path):`, opts.defaultPath ?? '');
}

/**
 * Show a saved file in the OS file manager (VS Code only: `reveal_in_os`,
 * dagPanel.ts). The browser build cannot reach the file system; callers
 * show the path instead.
 */
export async function revealInOs(path: string): Promise<void> {
  if (!vscode) throw new Error('Show in folder needs the VS Code extension');
  await callVSCode('reveal_in_os', { path });
}

export function addNotificationHandler(handler: MessageHandler): () => void {
  _notificationHandlers.add(handler);
  return () => _notificationHandlers.delete(handler);
}

/**
 * Call a backend method. Works in both VS Code and standalone modes.
 *
 * In VS Code mode: sends a postMessage to the extension host, which
 * forwards it to the Python JSON-RPC server.
 *
 * In standalone mode: translates the method + params into a fetch() call
 * to the equivalent REST endpoint.
 */
/**
 * Read-only methods whose concurrent duplicates may share one request.
 *
 * Independent components legitimately need the same data — EditTab wants the
 * hypothesis *ids* while HypothesisTabs wants the full records, so both call
 * `list_hypotheses` on mount and the backend serves it twice (four times, for
 * the endpoints two components each fetch). Coalescing collapses that without
 * forcing the components into a shared provider.
 *
 * Deliberately an explicit list rather than a `get_`/`list_` prefix rule: a
 * mutation mis-classified as coalescable would be silently dropped when it
 * happened to overlap an identical in-flight call. Adding a read endpoint here
 * is a cheap, reversible win; adding a mutation is a correctness bug.
 */
const COALESCABLE_METHODS = new Set([
  'get_info',
  'get_schema',
  'get_registry',
  'get_run_option_defaults',
  'get_notes',
  'get_pipeline',
  'get_layout',
  'get_parameters',
  'get_path_inputs',
  'get_hidden_edges',
  'get_hidden_pipelines',
  'get_variables_list',
  'list_glue',
  'list_pipelines',
  'list_hypotheses',
]);

/** In-flight coalescable requests, keyed by method + params; a change notice
 *  from the server ends sharing (requestCoalescer.ts). */
const coalescer = new RequestCoalescer();

/**
 * Every server push passes through here first (the WebSocket in the browser,
 * postMessage in VS Code), so a read sent before a change is never shared
 * with a caller reacting to that change.
 */
export function noteServerMessage(msg: Record<string, unknown>): void {
  const kind = (msg.type ?? msg.method) as string | undefined;
  const detached = coalescer.noteServerMessage(kind);
  if (detached.length) {
    console.info(
      `[api] ${kind}: ${detached.length} in-flight read(s) sent before it are no longer shared`,
      detached.map(k => k.slice(0, 80)),
    );
  }
}

/**
 * The pipeline page's undo stack — the default surface for every undoable
 * request. A Plot Studio passes its own (`{ stack }`). docs/claude/undo-redo.md.
 */
export const pageUndo = new UndoStack((method, params) => callBackend(method, params), 'page');

/**
 * Put a restarted surface's undo/redo steps back, from the backend's persisted
 * change log (`history_recent`, plan-canvas-as-document Q5). Once per stack
 * and only while it is empty, so a live session's own order is never
 * replaced. A failure leaves the stack empty: undo of earlier edits is lost,
 * nothing else.
 */
const seeded = new WeakSet<UndoStack>();
export async function seedUndo(stack: UndoStack = pageUndo): Promise<void> {
  if (seeded.has(stack)) return;
  seeded.add(stack);
  try {
    const r = await send('history_recent', { surface: stack.name }) as {
      past?: { change_id: string; label: string }[];
      future?: { change_id: string; label: string }[];
    };
    stack.seed(
      (r?.past ?? []).map(e => ({ changeId: e.change_id, label: e.label })),
      (r?.future ?? []).map(e => ({ changeId: e.change_id, label: e.label })),
    );
  } catch (err) {
    console.warn('[undo] history_recent failed; earlier edits cannot be undone', err);
  }
}

export interface CallOptions {
  /** The surface whose undo stack records this request; default pageUndo,
   * null = record on the backend but push onto no stack. */
  stack?: UndoStack | null;
  /** Share one undo step across requests in different tasks (`newChange`). */
  change?: Change;
}

/**
 * `{method: label}` for every method the backend records for undo. The
 * backend's Handler table owns the list (`history_status`); this is a cached
 * read of it. A failed read is not cached, so the next request retries.
 */
let undoable: Promise<Record<string, string>> | null = null;
function undoableMethods(): Promise<Record<string, string>> {
  if (!undoable) {
    undoable = send('history_status', {})
      .then(raw => ((raw as { methods?: Record<string, string> })?.methods ?? {}))
      .catch(err => {
        console.warn('[undo] history_status failed; this request is not undoable', err);
        undoable = null;
        return {};
      });
  }
  return undoable;
}

function send(method: string, rawParams: Record<string, unknown>): Promise<unknown> {
  const params = askingTab ? { ...rawParams, _tab: askingTab } : rawParams;
  return vscode ? callVSCode(method, params) : callFetch(method, params);
}

/** The backend's `{ok: false, error}` answer — a refusal changes nothing. */
function refused(result: unknown): boolean {
  return typeof result === 'object' && result !== null && (result as { ok?: unknown }).ok === false;
}

/**
 * A method's request params: the generated request model for every method
 * with one (`ApiParams`, from the backend's handler table, P5 stage 5), so a
 * misspelled or mistyped field is a compile error. Any other method (no
 * request model, one registered outside the table, or a name only known at
 * run time) takes an untyped object, as before.
 */
export type BackendParams<M extends string> = M extends keyof ApiParams
  ? ApiParams[M]
  : Record<string, unknown>

/** `[params, options]` for `callBackend(method, ...)`: params are required
 *  when the request model has a required field. */
export type BackendArgs<M extends string> = M extends keyof ApiParams
  ? {} extends ApiParams[M]
    ? [params?: ApiParams[M], options?: CallOptions]
    : [params: ApiParams[M], options?: CallOptions]
  : [params?: Record<string, unknown>, options?: CallOptions]

/**
 * The tab the user is in (the breadcrumb's first crumb), sent with every
 * request: a submodule's ports, colours and runs are its tab's
 * (backend domain/tabs.py). ScopeProvider is the one writer; null in a window
 * with no canvas.
 */
let askingTab: string | null = null;
export function setAskingTab(tab: string | null): void {
  askingTab = tab;
}

export async function callBackend<M extends string>(
  method: M,
  ...[params = {} as BackendParams<M>, options = {}]: BackendArgs<M>
): Promise<unknown> {
  // Taken SYNCHRONOUSLY, before any await: requests started in one task
  // share one undo step (undo.ts taskChange).
  const change = COALESCABLE_METHODS.has(method) || method.startsWith('history_')
    ? null
    : (options.change ?? taskChange());
  if (change) {
    const label = (await undoableMethods())[method];
    if (label !== undefined) {
      change.label ??= label;
      const stack = options.stack === undefined ? pageUndo : options.stack;
      // The stack's name travels with the change so a restarted surface can
      // put back ITS steps and no other (seedUndo, history_recent).
      const result = await send(method, {
        ...params,
        _change: { id: change.id, label: change.label, surface: stack?.name ?? null },
      });
      if (stack && !refused(result)) stack.pushServer(change.id, change.label);
      return result;
    }
  }
  return callUnrecorded(method, params as Record<string, unknown>);
}

function callUnrecorded(method: string, params: Record<string, unknown>): Promise<unknown> {
  if (!COALESCABLE_METHODS.has(method)) return send(method, params);

  // Same method, same params AND same tab — a different pipeline_id is a
  // different request and must not be served another scope's response.
  return coalescer.run(
    `${method}:${JSON.stringify(params)}:${askingTab ?? ''}`,
    () => send(method, params),
  );
}

function callVSCode(method: string, params: Record<string, unknown>): Promise<unknown> {
  return rpc!.call(method, params);
}

/**
 * Standalone mode: map method names to REST endpoints.
 */
async function callFetch(method: string, rawParams: Record<string, unknown>): Promise<unknown> {
  const routes: Record<string, { path: string | ((p: Record<string, unknown>) => string); method?: string; body?: boolean }> = {
    get_pipeline:           { path: (p) => `/api/pipeline?pipeline_id=${encodeURIComponent((p.pipeline_id as string) ?? 'main')}${p.run_states === false ? '&run_states=false' : ''}${p.include_history === true ? '&include_history=true' : ''}` },
    get_layout:             { path: (p) => `/api/layout?pipeline_id=${encodeURIComponent((p.pipeline_id as string) ?? 'main')}` },
    get_schema:             { path: '/api/schema' },
    schema_inventory:       { path: '/api/inventory', method: 'POST', body: true },
    export_schema_inventory: { path: '/api/inventory/export', method: 'POST', body: true },
    inventory_row_override: { path: '/api/inventory/row-override', method: 'POST', body: true },
    exclude_schema_combo:   { path: '/api/inventory/exclude', method: 'POST', body: true },
    include_schema_combo:   { path: '/api/inventory/include', method: 'POST', body: true },
    data_view:              { path: '/api/data-view', method: 'POST', body: true },
    cleanup_outdated:       { path: '/api/data-view/cleanup-outdated', method: 'POST', body: true },
    restore_function_code:  { path: (p) => `/api/function/${encodeURIComponent(p.name as string)}/restore-code`, method: 'POST' },
    set_key_roles:          { path: '/api/schema/roles', method: 'POST', body: true },
    variable_expectation:   { path: '/api/expectation', method: 'POST', body: true },
    expectation_badges:     { path: '/api/expectation/badges', method: 'POST', body: true },
    expectation_coverage:   { path: '/api/expectation/coverage', method: 'POST', body: true },
    follow_location:        { path: '/api/expectation/follow', method: 'POST', body: true },
    set_key_expectation:    { path: '/api/expectation/key', method: 'POST', body: true },
    mark_expectation:       { path: '/api/expectation/mark', method: 'POST', body: true },
    unmark_expectation:     { path: '/api/expectation/unmark', method: 'POST', body: true },
    get_schema_key_types:   { path: '/api/schema/key-types' },
    schema_key_type_impact: { path: '/api/schema/key-types/impact', method: 'POST', body: true },
    set_schema_key_type:    { path: (p) => `/api/schema/key-types/${encodeURIComponent(p.key as string)}`, method: 'PUT', body: true },
    get_key_orders:         { path: '/api/schema/key-orders' },
    set_key_order:          { path: '/api/schema/key-orders', method: 'POST', body: true },
    delete_key_order:       { path: '/api/schema/key-orders/delete', method: 'POST', body: true },
    get_derived_keys:       { path: '/api/schema/derived-keys' },
    set_derived_key:        { path: '/api/schema/derived-keys', method: 'POST', body: true },
    delete_derived_key:     { path: '/api/schema/derived-keys/delete', method: 'POST', body: true },
    rename_derived_key:     { path: '/api/schema/derived-keys/rename', method: 'POST', body: true },
    get_name_conflicts:     { path: '/api/schema/name-conflicts', method: 'POST', body: true },
    get_info:               { path: '/api/info' },
    create_project:         { path: '/api/bootstrap/create', method: 'POST', body: true },
    open_project:           { path: '/api/bootstrap/open', method: 'POST', body: true },
    get_registry:           { path: '/api/registry' },
    get_run_option_defaults: { path: '/api/run-option-defaults' },
    get_function_params:    { path: (p) => `/api/function/${encodeURIComponent(p.name as string)}/params` },
    get_function_source:    { path: (p) => `/api/function/${encodeURIComponent(p.name as string)}/source` },
    get_function_doc:       { path: (p) => `/api/function/${encodeURIComponent(p.name as string)}/doc` },
    get_notes:              { path: '/api/notes' },
    set_note:               { path: (p) => `/api/notes/${encodeURIComponent(p.key as string)}`, method: 'PUT', body: true },
    get_variable_records:   { path: (p) => `/api/variables/${encodeURIComponent(p.name as string)}/records` },
    get_variable_plot_data: { path: (p) => `/api/variables/${encodeURIComponent(p.name as string)}/plot-data` },
    get_data_preview:       { path: '/api/variables/preview', method: 'POST', body: true },
    get_merge_columns:      { path: '/api/merge/columns', method: 'POST', body: true },
    get_variable_columns:   { path: (p) => `/api/variables/${encodeURIComponent((p.variable_type as string) ?? (p.name as string))}/columns` },
    plan_column_groups:     { path: '/api/variables/column-groups/plan', method: 'POST', body: true },
    get_variables_list:     { path: '/api/variables' },
    list_data_tables:       { path: '/api/data-tables' },
    get_parameters:         { path: '/api/parameters' },
    get_path_inputs:        { path: '/api/path-inputs' },
    put_layout:             { path: (p) => `/api/layout/${encodeURIComponent(p.node_id as string)}`, method: 'PUT', body: true },
    delete_layout:          { path: (p) => `/api/layout/${encodeURIComponent(p.node_id as string)}`, method: 'DELETE' },
    put_edge:               { path: (p) => `/api/edges/${encodeURIComponent(p.edge_id as string)}`, method: 'PUT', body: true },
    delete_edge:            { path: (p) => `/api/edges/${encodeURIComponent(p.edge_id as string)}`, method: 'DELETE', body: true },
    unhide_edge:            { path: (p) => `/api/edges/${encodeURIComponent(p.edge_id as string)}/unhide`, method: 'POST', body: true },
    get_hidden_edges:       { path: (p) => `/api/edges/hidden${p.pipeline_id ? `?pipeline_id=${encodeURIComponent(p.pipeline_id as string)}` : ''}` },
    hide_combo:             { path: (p) => `/api/functions/${encodeURIComponent(p.function_name as string)}/hidden_combos`, method: 'POST', body: true },
    unhide_combo:           { path: (p) => `/api/functions/hidden_combos/${encodeURIComponent(p.node_id as string)}`, method: 'DELETE' },
    list_hidden_combos:     { path: (p) => `/api/functions/${encodeURIComponent(p.function_name as string)}/hidden_combos` },
    hide_parameter_value:   { path: (p) => `/api/parameters/${encodeURIComponent(p.name as string)}/hidden_values/${encodeURIComponent(p.value as string)}`, method: 'POST', body: true },
    unhide_parameter_value: { path: (p) => `/api/parameters/${encodeURIComponent(p.name as string)}/hidden_values/${encodeURIComponent(p.value as string)}`, method: 'DELETE', body: true },
    set_parameter_group_checked: { path: (p) => `/api/parameters/${encodeURIComponent(p.name as string)}/group_checked`, method: 'POST', body: true },
    list_hidden_parameter_values: { path: (p) => `/api/parameters/hidden_values?pipeline_id=${encodeURIComponent((p.pipeline_id as string) ?? 'main')}` },
    create_parameter:       { path: '/api/parameters', method: 'POST', body: true },
    // Glue nodes (docs/claude/free-code-glue-nodes.md). There is deliberately
    // NO run endpoint: a glue node executes only as part of the run of
    // whichever function consumes it.
    list_glue:              { path: '/api/glue' },
    get_glue:               { path: (p) => `/api/glue/${encodeURIComponent(p.name as string)}` },
    get_glue_columns:       { path: (p) => `/api/glue/${encodeURIComponent(p.name as string)}/columns?variable_type=${encodeURIComponent((p.variable_type as string) ?? '')}` },
    create_glue:            { path: '/api/glue', method: 'POST', body: true },
    save_glue:              { path: '/api/glue', method: 'PUT', body: true },
    delete_glue:            { path: (p) => `/api/glue/${encodeURIComponent(p.name as string)}`, method: 'DELETE' },
    // Entity edits write straight to source (docs/claude/entity-editability-model.md).
    // Params match the JSON-RPC handlers field-for-field so callBackend behaves
    // identically over both transports — a mismatch here is invisible in the
    // browser and only breaks the VS Code extension.
    update_parameter:       { path: (p) => `/api/parameters/${encodeURIComponent(p.name as string)}`, method: 'PUT', body: true },
    delete_parameter:       { path: (p) => `/api/parameters/${encodeURIComponent(p.name as string)}`, method: 'DELETE', body: true },
    refresh_parameter_source: { path: (p) => `/api/parameters/${encodeURIComponent(p.name as string)}/refresh-source`, method: 'POST' },
    create_path_input:      { path: '/api/path-inputs', method: 'POST', body: true },
    update_path_input:      { path: (p) => `/api/path-inputs/${encodeURIComponent(p.name as string)}`, method: 'PUT', body: true },
    rename_path_input:      { path: (p) => `/api/path-inputs/${encodeURIComponent(p.name as string)}/rename`, method: 'POST', body: true },
    delete_path_input:      { path: (p) => `/api/path-inputs/${encodeURIComponent(p.name as string)}`, method: 'DELETE', body: true },
    deep_copy_path_input:   { path: (p) => `/api/path-inputs/${encodeURIComponent(p.node_id as string)}/deep-copy`, method: 'POST' },
    get_path_input_folder:  { path: (p) => `/api/path-inputs/${encodeURIComponent(p.name as string)}/folder` },
    set_path_input_folder:  { path: (p) => `/api/path-inputs/${encodeURIComponent(p.name as string)}/folder`, method: 'PUT', body: true },
    path_input_locations:   { path: (p) => `/api/path-inputs/${encodeURIComponent(p.name as string)}/locations`, method: 'POST', body: true },
    get_entity_editability: { path: (p) => `/api/entities/${encodeURIComponent(p.kind as string)}/${encodeURIComponent(p.name as string)}/editability` },
    delete_entity_plan:     { path: '/api/entities/delete-plan', method: 'POST', body: true },
    delete_entity:          { path: '/api/entities/delete', method: 'POST', body: true },
    put_node_config:        { path: (p) => `/api/layout/${encodeURIComponent(p.node_id as string)}/config`, method: 'PUT', body: true },
    set_shown_argument:     { path: (p) => `/api/layout/${encodeURIComponent(p.node_id as string)}/arguments`, method: 'PUT', body: true },
    set_output_ports:       { path: (p) => `/api/layout/${encodeURIComponent(p.node_id as string)}/outputs`, method: 'PUT', body: true },
    set_distribute:         { path: (p) => `/api/layout/${encodeURIComponent(p.node_id as string)}/distribute`, method: 'PUT', body: true },
    set_where_filters:      { path: (p) => `/api/layout/${encodeURIComponent(p.node_id as string)}/where`, method: 'PUT', body: true },
    start_run:              { path: '/api/run', method: 'POST', body: true },
    get_schema_level:       { path: '/api/schema-level', method: 'POST', body: true },
    run_report:             { path: '/api/run-report', method: 'POST', body: true },
    list_runs:              { path: (p) => `/api/runs?limit=${encodeURIComponent(String(p.limit ?? 100))}` },
    cancel_run:             { path: (p) => `/api/run/${encodeURIComponent(p.run_id as string)}/cancel`, method: 'POST' },
    force_cancel_run:       { path: (p) => `/api/run/${encodeURIComponent(p.run_id as string)}/force-cancel`, method: 'POST' },
    get_matlab_engine_status: { path: '/api/matlab-engine' },
    restart_matlab_engine:  { path: '/api/matlab-engine/restart', method: 'POST' },
    refresh_module:         { path: '/api/refresh', method: 'POST' },
    create_variable:        { path: '/api/variables/create', method: 'POST', body: true },
    create_builtin_function: { path: '/api/functions/builtin', method: 'POST', body: true },
    create_function:        { path: '/api/functions/new', method: 'POST', body: true },
    get_function_code:      { path: (p) => `/api/functions/${encodeURIComponent(p.name as string)}/code` },
    save_function_code:     { path: (p) => `/api/functions/${encodeURIComponent(p.name as string)}/code`, method: 'PUT', body: true },
    refresh_function_source: { path: (p) => `/api/functions/${encodeURIComponent(p.name as string)}/refresh-source`, method: 'POST' },
    get_project_code:       { path: '/api/project/code' },
    refresh_project:        { path: '/api/project/refresh', method: 'POST' },
    clear_data_plan:        { path: '/api/project/clear-data/plan' },
    clear_data:             { path: '/api/project/clear-data', method: 'POST', body: true },
    schema_key_proposal:    { path: '/api/project/schema-keys/proposal', method: 'POST', body: true },
    change_schema_keys:     { path: '/api/project/schema-keys', method: 'POST', body: true },
    save_schema_drawing:    { path: '/api/project/schema-keys/drawing', method: 'POST', body: true },
    suggest_key_orders:     { path: '/api/project/schema-keys/order-suggestion' },
    apply_key_order_suggestion: { path: '/api/project/schema-keys/order-suggestion', method: 'POST', body: true },
    get_project_paths:      { path: '/api/project/paths' },
    add_project_path:       { path: '/api/project/paths', method: 'POST', body: true },
    remove_project_path:    { path: (p) => `/api/project/paths?path=${encodeURIComponent(p.path as string)}`, method: 'DELETE' },
    set_entities_file:      { path: '/api/project/entities-file', method: 'POST', body: true },
    set_output_folder:      { path: '/api/project/output-folder', method: 'POST', body: true },
    clear_entities_file:    { path: '/api/project/entities-file', method: 'DELETE' },
    // Nested-pipeline scopes (method names match the JSON-RPC handlers in server.py)
    list_pipelines:         { path: '/api/pipelines' },
    create_pipeline:        { path: '/api/pipelines', method: 'POST', body: true },
    rename_pipeline:        { path: (p) => `/api/pipelines/${encodeURIComponent(p.pipeline_id as string)}`, method: 'PUT', body: true },
    delete_pipeline:        { path: (p) => `/api/pipelines/${encodeURIComponent(p.pipeline_id as string)}`, method: 'DELETE' },
    unhide_pipeline:        { path: (p) => `/api/pipelines/${encodeURIComponent(p.pipeline_id as string)}/unhide`, method: 'POST' },
    get_hidden_pipelines:   { path: '/api/pipelines/hidden' },
    list_hypotheses:        { path: '/api/hypotheses' },
    create_hypothesis:      { path: '/api/hypotheses', method: 'POST', body: true },
    update_hypothesis:      { path: (p) => `/api/hypotheses/${encodeURIComponent(p.pipeline_id as string)}`, method: 'PUT', body: true },
    delete_hypothesis:      { path: (p) => `/api/hypotheses/${encodeURIComponent(p.pipeline_id as string)}`, method: 'DELETE' },
    get_pipeline_interface: { path: (p) => `/api/pipelines/${encodeURIComponent(p.pipeline_id as string)}/interface` },
    rename_port:            { path: () => `/api/ports/rename`, method: 'POST', body: true },
    set_port_default:       { path: () => `/api/ports/default`, method: 'POST', body: true },
    get_port_default_info:  { path: (p) => `/api/ports/${encodeURIComponent(p.node_id as string)}/default` },
    duplicate_placement:    { path: (p) => `/api/pipeline-uses/${encodeURIComponent(p.use_id as string)}/duplicate`, method: 'POST', body: true },
    extract_to_submodule:   { path: (p) => `/api/pipelines/${encodeURIComponent(p.pipeline_id as string)}/extract`, method: 'POST', body: true },
    duplicate_pipeline:     { path: (p) => `/api/pipelines/${encodeURIComponent(p.pipeline_id as string)}/duplicate`, method: 'POST', body: true },
    duplicate_hypothesis:   { path: (p) => `/api/hypotheses/${encodeURIComponent(p.pipeline_id as string)}/duplicate`, method: 'POST', body: true },
    export_pipeline:        { path: (p) => `/api/pipelines/${encodeURIComponent(p.pipeline_id as string)}/export` },
    import_pipeline:        { path: '/api/pipelines/import', method: 'POST', body: true },
    export_pipeline_code:   { path: (p) => `/api/pipelines/${encodeURIComponent(p.pipeline_id as string)}/export-code` },
    // Libraries (.claude/plan-portability.md Stage 10a).
    list_libraries:          { path: '/api/libraries' },
    library_placement_check: { path: (p) => `/api/libraries/placement-check?pipeline_id=${encodeURIComponent(p.pipeline_id as string)}` },
    declare_library_requirements: { path: '/api/libraries/declare', method: 'POST', body: true },
    share_library_defaults:  { path: (p) => `/api/libraries/share-defaults?pipeline_id=${encodeURIComponent(p.pipeline_id as string)}` },
    share_as_library:        { path: '/api/libraries/share', method: 'POST', body: true },
    export_library:          { path: '/api/libraries/export', method: 'POST', body: true },
    describe_library_file:   { path: (p) => `/api/libraries/file-info?path=${encodeURIComponent(p.path as string)}&into_dir=${encodeURIComponent(p.into_dir as string)}` },
    import_library_file:     { path: '/api/libraries/import', method: 'POST', body: true },
    add_library:             { path: '/api/libraries', method: 'POST', body: true },
    remove_library:          { path: (p) => `/api/libraries?name=${encodeURIComponent(p.name as string)}`, method: 'DELETE' },
    sync_libraries:          { path: '/api/libraries/sync', method: 'POST' },
    make_library_copy:       { path: '/api/libraries/copy', method: 'POST', body: true },
    // Tunables of a placed library pipeline (.claude/plan-library-fork-chain.md E1-E5).
    placement_tunables:      { path: (p) => `/api/pipeline-uses/${encodeURIComponent(p.use_id as string)}/tunables` },
    set_step_value:          { path: (p) => `/api/pipeline-uses/${encodeURIComponent(p.use_id as string)}/tunables`, method: 'PUT', body: true },
    promote_step_value:      { path: (p) => `/api/pipeline-uses/${encodeURIComponent(p.use_id as string)}/tunables/promote`, method: 'POST', body: true },
    project_tunables:        { path: '/api/tunables' },
    // Whole-project bundles (.claude/plan-portability.md Stage 8).
    get_export_options:     { path: '/api/bundles/export-options' },
    export_project_bundle:  { path: '/api/bundles/export', method: 'POST', body: true },
    verify_reproduction:    { path: '/api/bundles/verify', method: 'POST', body: true },
    paste_nodes:            { path: (p) => `/api/pipelines/${encodeURIComponent(p.pipeline_id as string)}/paste-nodes`, method: 'POST', body: true },
    add_pipeline_use:       { path: (p) => `/api/pipelines/${encodeURIComponent(p.parent_pipeline_id as string)}/uses`, method: 'POST', body: true },
    remove_pipeline_use:    { path: (p) => `/api/pipeline-uses/${encodeURIComponent(p.use_id as string)}`, method: 'DELETE' },
    update_use_binding:     { path: (p) => `/api/pipeline-uses/${encodeURIComponent(p.use_id as string)}/binding`, method: 'PUT', body: true },
    get_pipeline_plan:      { path: (p) => `/api/pipelines/${encodeURIComponent(p.pipeline_id as string)}/plan?target=${encodeURIComponent((p.target as string) ?? '')}` },
    start_pipeline_run:     { path: (p) => `/api/pipelines/${encodeURIComponent(p.pipeline_id as string)}/run`, method: 'POST', body: true },
    // The canvas node's location tree.
    node_location_tree:     { path: '/api/provenance/node-location-tree', method: 'POST', body: true },
    // Variants popup (.claude/plan-variants-popup.md): cards, pins, deletion.
    variable_variants:      { path: '/api/variants/cards', method: 'POST', body: true },
    pin_variant:            { path: '/api/variants/pin', method: 'POST', body: true },
    release_pin:            { path: '/api/variants/release-pin', method: 'POST', body: true },
    pin_newest_variant:     { path: '/api/variants/pin-newest', method: 'POST', body: true },
    delete_variant_plan:    { path: '/api/variants/delete-plan', method: 'POST', body: true },
    delete_variant:         { path: '/api/variants/delete', method: 'POST', body: true },
    run_pin_conflicts:      { path: '/api/variants/run-pin-conflicts', method: 'POST', body: true },
    // Endpoint presentation (plot_/stat_ artifacts, report)
    get_endpoint_artifacts: { path: (p) => `/api/endpoints/${encodeURIComponent(p.fn_name as string)}/artifacts` },
    write_report:           { path: '/api/report', method: 'POST' },
    // Plot Studio (docs/claude/plotting-library-design.md). All POST + body:
    // a spec is a nested object, not something to squeeze into a query string.
    plot_describe:          { path: '/api/plot/describe', method: 'POST', body: true },
    plot_slot_candidates:   { path: '/api/plot/slot-candidates', method: 'POST', body: true },
    plot_layer_label:       { path: '/api/plot/layer-label', method: 'POST', body: true },
    plot_describe_function: { path: '/api/plot/describe-function', method: 'POST', body: true },
    plot_capabilities:      { path: '/api/plot/capabilities', method: 'POST', body: true },
    plot_node_figure:       { path: '/api/plot/node-figure', method: 'POST', body: true },
    plot_node_save:         { path: '/api/plot/node-save', method: 'POST', body: true },
    plot_resolve:           { path: '/api/plot/resolve', method: 'POST', body: true },
    plot_mark_members:      { path: '/api/plot/mark-members', method: 'POST', body: true },
    plot_variant_graph:     { path: '/api/plot/variant-graph', method: 'POST', body: true },
    plot_grouping_graph:    { path: '/api/plot/grouping-graph', method: 'POST', body: true },
    plot_grouping_columns:  { path: '/api/plot/grouping-columns', method: 'POST', body: true },
    plot_grouping_default_variant: { path: '/api/plot/grouping-default-variant', method: 'POST', body: true },
    plot_location_tree:     { path: '/api/plot/locations', method: 'POST', body: true },
    plot_export:            { path: '/api/plot/export', method: 'POST', body: true },
    plot_add_to_pipeline:   { path: '/api/plot/add-to-pipeline', method: 'POST', body: true },
    plot_duplicate_instance: { path: '/api/plot/duplicate-instance', method: 'POST', body: true },
    // Named variant pins, saved as statements about the plotted variable.
    // Returns a job id immediately; progress arrives as notifications. One
    // figure or the whole fan-out — `figure_index` is the only difference, and
    // neither fits a request/response budget: one full-resolution figure is
    // minutes of work, against the 30 s timeout below.
    plot_save_start:        { path: '/api/plot/save', method: 'POST', body: true },
    plot_invalidate:        { path: '/api/plot/invalidate', method: 'POST' },
    // Saved plots: named, per-variable, kept in the project database
    // (.claude/plan-saved-plots.md). "hide" is Remove — nothing is deleted.
    plot_saved_list:        { path: '/api/plot/saved/list', method: 'POST', body: true },
    plot_saved_save:        { path: '/api/plot/saved/save', method: 'POST', body: true },
    plot_saved_open:        { path: '/api/plot/saved/open', method: 'POST', body: true },
    plot_saved_rename:      { path: '/api/plot/saved/rename', method: 'POST', body: true },
    plot_saved_hide:        { path: '/api/plot/saved/hide', method: 'POST', body: true },
    plot_saved_history:     { path: '/api/plot/saved/history', method: 'POST', body: true },
    plot_saved_follow_latest: { path: '/api/plot/saved/follow-latest', method: 'POST', body: true },
    // Plot presets: settings without the data, project-wide; applied to any
    // variable (.claude/plan-plot-presets.md). "hide" is Remove.
    plot_preset_list:       { path: '/api/plot/presets/list', method: 'POST', body: true },
    plot_preset_save:       { path: '/api/plot/presets/save', method: 'POST', body: true },
    plot_preset_apply:      { path: '/api/plot/presets/apply', method: 'POST', body: true },
    plot_preset_rename:     { path: '/api/plot/presets/rename', method: 'POST', body: true },
    plot_preset_hide:       { path: '/api/plot/presets/hide', method: 'POST', body: true },
    stats_open:             { path: '/api/stats/open', method: 'POST', body: true },
    stats_compute:          { path: '/api/stats/compute', method: 'POST', body: true },
    stats_preview:          { path: '/api/stats/preview', method: 'POST', body: true },
    stats_guide_log:        { path: '/api/stats/guide-log', method: 'POST', body: true },
    stats_export:           { path: '/api/stats/export', method: 'POST', body: true },
    stats_marks:           { path: '/api/stats/marks', method: 'POST', body: true },
    stats_saved_list:       { path: '/api/stats/saved/list', method: 'POST' },
    stats_saved_save:       { path: '/api/stats/saved/save', method: 'POST', body: true },
    stats_saved_rename:     { path: '/api/stats/saved/rename', method: 'POST', body: true },
    stats_saved_hide:       { path: '/api/stats/saved/hide', method: 'POST', body: true },
    stats_saved_history:    { path: '/api/stats/saved/history', method: 'POST', body: true },
    stats_preset_list:      { path: '/api/stats/presets/list', method: 'POST' },
    stats_preset_save:      { path: '/api/stats/presets/save', method: 'POST', body: true },
    stats_preset_apply:     { path: '/api/stats/presets/apply', method: 'POST', body: true },
    stats_preset_hide:      { path: '/api/stats/presets/hide', method: 'POST', body: true },
    stats_preset_rename:    { path: '/api/stats/presets/rename', method: 'POST', body: true },
    stats_export_code:      { path: '/api/stats/export-code', method: 'POST', body: true },
    // Plot Studio's step-by-step view: the shared first screens (scistackstats.guide.plot_guide).
    stats_plot_guide:       { path: '/api/stats/plot-guide', method: 'POST', body: true },
    stats_add_to_pipeline:  { path: '/api/stats/add-to-pipeline', method: 'POST', body: true },
    stats_formula_check:    { path: '/api/stats/formula/check', method: 'POST', body: true },
    stats_formula_apply:    { path: '/api/stats/formula/apply', method: 'POST', body: true },
    plot_preset_history:    { path: '/api/plot/presets/history', method: 'POST', body: true },
    // One edit to the project's [aliases] in scistack.toml (scifor.project.aliases).
    plot_project_alias_set: { path: '/api/plot/project-alias', method: 'POST', body: true },
    plot_project_color_set: { path: '/api/plot/project-color', method: 'POST', body: true },
    // Plot types and figure hooks (.claude/plan-plot-types-first-class.md).
    plot_new_file:          { path: '/api/plot/new-file', method: 'POST', body: true },
    plot_figure_hooks:      { path: '/api/plot/figure-hooks', method: 'POST', body: true },
    // An error boundary's report — see components/ClientErrorBoundary.tsx.
    report_client_error:    { path: '/api/client-error', method: 'POST', body: true },
    // Which bundle this webview runs, once on load — see bundleBuild.ts.
    report_client_build:    { path: '/api/client-build', method: 'POST', body: true },
    // How long one figure step took, click to drawn — see PlotStudio/figureStepTiming.ts.
    report_client_timing:   { path: '/api/client-timing', method: 'POST', body: true },
    // Which canvas refresh wiped a just-placed item — see DAG/canvasRefreshLog.ts.
    report_canvas_refresh:  { path: '/api/client-canvas-refresh', method: 'POST', body: true },
    // A step into a submodule, as the breadcrumb took it — see context/descendInto.ts.
    report_scope_navigation: { path: '/api/client-scope-navigation', method: 'POST', body: true },
    // Which studio opened, from which entry point (docs/claude/studio-unification.md).
    report_studio_open:     { path: '/api/client-studio-open', method: 'POST', body: true },
    // Undo / redo (docs/claude/undo-redo.md). The change id is in the body;
    // a request's own undo metadata travels in the X-SciStack-Change header.
    history_status:         { path: '/api/history/status' },
    history_recent:         { path: (p) => `/api/history/recent?surface=${encodeURIComponent((p.surface as string) ?? 'page')}` },
    history_undo:           { path: '/api/history/undo', method: 'POST', body: true },
    history_redo:           { path: '/api/history/redo', method: 'POST', body: true },
  };

  const route = routes[method];
  if (!route) throw new Error(`Unknown method: ${method}`);

  // Undo metadata travels in a header on HTTP (the backend reads it in
  // api/handlers.py install_routes), so it never lands in a URL or a body
  // the route does not have.
  const { _change, _tab, ...params } = rawParams;
  const url = typeof route.path === 'function' ? route.path(params) : route.path;
  const httpMethod = route.method ?? 'GET';

  const headers: Record<string, string> = {};
  if (_change) headers['X-SciStack-Change'] = JSON.stringify(_change);
  if (_tab) headers['X-SciStack-Tab'] = encodeURIComponent(_tab as string);
  const fetchOpts: RequestInit = { method: httpMethod, headers };
  if (route.body && httpMethod !== 'GET') {
    headers['Content-Type'] = 'application/json';
    fetchOpts.body = JSON.stringify(params);
  }

  const res = await fetch(url, fetchOpts);
  if (!res.ok) {
    // FastAPI validation guards return {"detail": <message>}; surface the
    // backend's message verbatim (parity with the JSON-RPC error path).
    let detail = `${res.status} ${res.statusText}`;
    try {
      const err = await res.json();
      if (err && typeof err.detail === 'string') detail = err.detail;
    } catch { /* non-JSON error body */ }
    throw new Error(detail);
  }
  return res.json();
}

// Type declaration for acquireVsCodeApi (provided by VS Code Webview runtime)
declare function acquireVsCodeApi(): {
  postMessage(msg: unknown): void;
  getState(): unknown;
  setState(state: unknown): void;
};
