/**
 * Root application component.
 *
 * Layout:
 *   ┌───────────────────────────────┬─────────────┐
 *   │  header: SciStack + db name   │             │
 *   │  + Refresh/Report/Data/Keys/⋯ │             │
 *   ├────────────────────────────────┤  sidebar    │
 *   │  HypothesisTabs: tab strip +  │  (right 1/4,│
 *   │  Description row              │  full       │
 *   ├────────────────────────────────┤  screen    │
 *   │  PipelineDAG (RunsDock docked │  height)    │
 *   │  bottom-left)                 │             │
 *   │  StepPanel, when open         │             │
 *   └───────────────────────────────┴─────────────┘
 *
 * The header and HypothesisTabs live INSIDE the dagArea column (not
 * spanning the full window width) so the sidebar can run the full height
 * of the screen instead of starting below a full-width header row — the
 * header's buttons end up left-aligned over the (now narrower) canvas
 * column as a natural consequence, not via extra positioning.
 *
 * With no pipeline open, StartScreen takes the place of everything from the
 * breadcrumb down, and the right sidebar is gone (ScopeContext decides when).
 *
 * ⋯ → 📁 Paths… opens PathsPopup (formerly the sidebar's permanent
 * "Project" tab); RunsDock (formerly the sidebar's "Runs" tab) is now a
 * React Flow Panel inside PipelineDAG so run status stays visible without a
 * tab switch — see components/RunsDock.tsx and components/PathsPopup.tsx.
 * The sidebar itself no longer has its own tab bar either — see
 * components/Sidebar/Sidebar.tsx.
 *
 * Browser only: the LEFT panel (Pipelines / Runs / Data / Steps, sidePanel/SidePanel.tsx)
 * sits left of dagArea, collapsible and resizable. VS Code shows the same
 * component in its Activity Bar instead (docs/claude/left-panel.md).
 *
 * The sidebar's left edge drags to resize it (components/ResizeHandle.tsx);
 * "right 1/4" is only its width until it is first dragged.
 */

import { showMessage } from './components/dialogs'
import { useEffect, useState, useCallback, useMemo, type ReactNode } from "react";
import { useBackendMessage } from "./hooks/useBackendMessage";
import { ReactFlowProvider } from "@xyflow/react";
import PipelineDAG from "./components/DAG/PipelineDAG";
import Breadcrumb from "./components/DAG/Breadcrumb";
import HypothesisTabs from "./components/HypothesisTabs";
import PathsPopup from "./components/PathsPopup";
import { OPEN_PATHS_EVENT, openPaths, type PathsSection } from "./components/openPaths";
import InventoryPopup from "./components/InventoryPopup";
import CoveragePopup from "./components/Expectation/CoveragePopup";
import DataViewPopup from "./components/DataView/DataViewPopup";
import {
  OPEN_DATA_VIEW_EVENT,
  SHOW_LEGACY_DATA_ENTRIES,
  openDataView,
  type DataViewRequest,
} from "./components/DataView/openDataView";
import HeaderMoreMenu from "./components/HeaderMoreMenu";
import SchemaKeysButton from "./components/DAG/SchemaKeysButton";
import { SCHEMA_KEYS_CHANGED_EVENT } from "./components/SchemaKeysDialog";
import Sidebar from "./components/Sidebar/Sidebar";
import ResizeHandle, { useResizablePanel } from "./components/ResizeHandle";
import PipelineRunController from "./components/PipelineRunController";
import { RunLogProvider } from "./context/RunLogContext";
import { NodeFailuresProvider } from "./context/NodeFailuresContext";
import RemedyDialog from "./components/RemedyDialog";
import { StepViewProvider } from "./context/StepViewContext";
import StepPanel from "./components/StepView/StepPanel";
import { SelectedNodeProvider } from "./context/SelectedNodeContext";
import { SidebarSelectionProvider } from "./context/SidebarSelectionContext";
import { ScopeProvider, useScope } from "./context/ScopeContext";
import StartScreen from "./components/Pipelines/StartScreen";
import { PlanRunProvider } from "./context/PlanRunContext";
import { ClipboardProvider } from "./context/ClipboardContext";
import { addNotificationHandler, callBackend, isVSCodeMode } from "./api";
import { injectedDbName } from "./session";
import SidePanel from "./sidePanel/SidePanel";
import { browserSideHost } from "./sidePanel/sideHost";
import * as modalStyles from "./components/modalStyles";
import ProjectBootstrapWizard from "./components/Bootstrap/ProjectBootstrapWizard";

/**
 * Startup diagnostics reported by the backend's get_info response.
 * Populated by the Phase 8 project-open checks (scistack_gui.startup, e.g.
 * Windows-written config paths); a blocking one stops interaction until the
 * user fixes it.
 */
interface StartupError {
  kind: string;
  message: string;
  details: string;
  blocking: boolean;
}

interface InfoResponse {
  db_loaded?: boolean;
  db_name?: string;
  startup_errors?: StartupError[];
}

const styles: Record<string, React.CSSProperties> = {
  root: {
    display: "flex",
    flexDirection: "column",
    width: "100%",
    height: "100%",
  },
  header: {
    display: "flex",
    alignItems: "center",
    gap: 12,
    padding: "10px 18px",
    background: "#1a1a2e",
    color: "#fff",
    fontSize: 14,
    flexShrink: 0,
  },
  title: {
    fontWeight: 700,
    fontSize: 16,
    letterSpacing: 0.5,
  },
  separator: {
    opacity: 0.4,
  },
  dbName: {
    fontFamily: "monospace",
    opacity: 0.8,
  },
  refreshCodeBtn: {
    marginLeft: "auto",
    padding: "4px 12px",
    background: "#2a2a4a",
    color: "#ccc",
    border: "1px solid #3a3a5a",
    borderRadius: 4,
    cursor: "pointer",
    fontSize: 12,
    fontFamily: "inherit",
  },
  reportBtn: {
    padding: "4px 12px",
    background: "#164e63",
    color: "#a5f3fc",
    border: "1px solid #0891b2",
    borderRadius: 4,
    cursor: "pointer",
    fontSize: 12,
    fontFamily: "inherit",
  },
  pathsBtn: {
    padding: "4px 12px",
    background: "#2a2a4a",
    color: "#ccc",
    border: "1px solid #3a3a5a",
    borderRadius: 4,
    cursor: "pointer",
    fontSize: 12,
    fontFamily: "inherit",
  },
  schemaKeys: {
    opacity: 0.6,
    fontSize: 12,
  },
  body: {
    display: "flex",
    flexDirection: "row",
    flex: 1,
    minHeight: 0,
  },
  dagArea: {
    flex: 3,
    minWidth: 0,
    minHeight: 0,
    display: "flex",
    flexDirection: "column",
  },
  canvasWrap: {
    flex: 1,
    minHeight: 0,
  },
  leftPanel: {
    position: "relative",
    width: 260,
    flex: "0 0 260px",
    minWidth: 0,
    borderRight: "1px solid #2a2a4a",
    background: "#12122a",
  },
  leftToggle: {
    position: "absolute",
    top: 4,
    right: 4,
    zIndex: 1,
    background: "transparent",
    border: "none",
    color: "#888",
    cursor: "pointer",
    fontSize: 14,
  },
  collapsedStrip: {
    flex: "0 0 18px",
    background: "#12122a",
    border: "none",
    color: "#888",
    cursor: "pointer",
    padding: 0,
  },
  rightToggle: {
    alignSelf: "flex-start",
    background: "transparent",
    border: "none",
    color: "#888",
    cursor: "pointer",
    fontSize: 14,
    lineHeight: "16px",
    padding: "2px 8px",
  },
  sidebarBody: {
    flex: 1,
    minHeight: 0,
  },
  sidebar: {
    display: "flex",
    flexDirection: "column",
    flex: 1,
    minWidth: 0,
    borderLeft: "1px solid #2a2a4a",
    background: "#12122a",
  },
  // --- Blocking startup-error dialog (Phase 8: stale lockfile handling) ---
  // Overlay/dialog/title chrome now lives in ./components/modalStyles —
  // these three entries are gone; see the red-accent override in
  // StartupErrorDialog below.
  startupDialogMessage: {
    fontSize: 13,
    lineHeight: 1.5,
    marginBottom: 12,
    whiteSpace: "pre-wrap" as const,
  },
  startupDialogDetails: {
    background: "#0f0f1e",
    border: "1px solid #2a2a4a",
    borderRadius: 4,
    padding: 10,
    fontFamily: "monospace",
    fontSize: 11,
    whiteSpace: "pre-wrap" as const,
    maxHeight: 260,
    overflow: "auto",
    color: "#ccc",
  },
  startupDialogFooter: {
    marginTop: 16,
    fontSize: 12,
    opacity: 0.75,
  },
};

export default function App() {
  const [schema, setSchema] = useState<{ keys: string[] }>({ keys: [] });
  // Seeded from the value the extension injected into this webview, so the
  // header names the right database from the first frame — no "loading…"
  // flash, and no way for it to disagree with the server this tab talks to.
  // The browser build has no injected session and falls back to get_info.
  const [dbName, setDbName] = useState(injectedDbName);
  // null = info not fetched yet; false = no project open (browser wizard);
  // true = normal DAG shell. VS Code always has a project open by the time
  // its webview mounts, so it never observes `false` here.
  const [dbLoaded, setDbLoaded] = useState<boolean | null>(null);
  const [restarting, setRestarting] = useState(false);
  const [refreshingCode, setRefreshingCode] = useState(false);
  const [reporting, setReporting] = useState(false);
  const [startupErrors, setStartupErrors] = useState<StartupError[]>([]);
  const [pathsOpen, setPathsOpen] = useState(false);
  const [pathsSection, setPathsSection] = useState<PathsSection | undefined>();
  const [inventoryOpen, setInventoryOpen] = useState(false);
  const [coverageOpen, setCoverageOpen] = useState(false);
  // The data view (GitHub #28): opened from the header, a node chip, a
  // variable's right-click, or the Activity Bar tree (openDataView).
  const [dataViewRequest, setDataViewRequest] = useState<DataViewRequest | null>(null);
  // The Activity Bar tree (extension host): a step or reason clicked there,
  // or "Clean up outdated…" on a session.
  useBackendMessage(useCallback((msg: Record<string, unknown>) => {
    const kind = (msg.type ?? msg.method) as string | undefined;
    if (kind !== "reveal_step" && kind !== "open_data_view") return;
    const p = (msg.params ?? {}) as { variables?: string[]; states?: string[]; cleanup?: boolean; node_id?: string };
    console.info(`[DataView] ${kind} from the extension`, p);
    openDataView({
      variables: p.variables && p.variables.length ? p.variables : null,
      states: p.states ?? [],
      cleanup: Boolean(p.cleanup),
    });
  }, []));
  useEffect(() => {
    const onOpen = (e: Event) => setDataViewRequest((e as CustomEvent<DataViewRequest>).detail ?? {});
    window.addEventListener(OPEN_DATA_VIEW_EVENT, onOpen);
    return () => window.removeEventListener(OPEN_DATA_VIEW_EVENT, onOpen);
  }, []);
  useEffect(() => {
    const onOpen = (e: Event) => {
      setPathsSection((e as CustomEvent<PathsSection | undefined>).detail ?? undefined);
      setPathsOpen(true);
    };
    window.addEventListener(OPEN_PATHS_EVENT, onOpen);
    return () => window.removeEventListener(OPEN_PATHS_EVENT, onOpen);
  }, []);
  // Drag the sidebar's left edge to resize it; until then it keeps its
  // quarter of the window (styles.sidebar). The canvas keeps >= 320 px.
  // Dragged well past its minimum, or by its button, it hides to a strip;
  // selecting a node never reopens it.
  // Browser only: the left panel (VS Code has it in the Activity Bar).
  const leftResize = useResizablePanel({
    panel: "leftPanel",
    edge: "right",
    min: 200,
    reserve: 560,
    collapsible: true,
  });
  const sideHost = useMemo(() => browserSideHost(dbName || "SciStack"), [dbName]);
  const sidebarResize = useResizablePanel({
    panel: "sidebar",
    edge: "left",
    min: 240,
    reserve: 320,
    collapsible: true,
  });

  // Endpoint report: db.inspect.write_report → self-contained index.html
  // (figures embedded). Standalone opens it via the artifacts file route;
  // the VS Code webview can't open new tabs, so it shows the path.
  const handleReport = useCallback(async () => {
    setReporting(true);
    try {
      const res = (await callBackend("write_report")) as {
        index_path: string;
      };
      if (isVSCodeMode) {
        void showMessage(`Report written to:\n${res.index_path}`);
      } else {
        window.open(
          `/api/artifacts/file?path=${encodeURIComponent(res.index_path)}`,
          "_blank",
        );
      }
    } catch (err) {
      void showMessage(`Report failed: ${(err as Error).message}`);
    } finally {
      setReporting(false);
    }
  }, []);

  // Lightweight alternative to Restart: re-imports the configured Python/
  // MATLAB files in-process (registry.refresh_all/refresh_module, already
  // implemented server-side — this just gives it a UI trigger) instead of
  // killing and respawning the whole Python process. Backend already
  // broadcasts dag_updated on success, which every discovery-consuming
  // component (EditTab, ProjectConfigPanel, etc.) listens for.
  const handleRefreshCode = useCallback(async () => {
    setRefreshingCode(true);
    try {
      await callBackend("refresh_module");
    } catch (err) {
      console.error("Refresh code failed:", err);
    } finally {
      setRefreshingCode(false);
    }
  }, []);

  const handleRestart = useCallback(async () => {
    setRestarting(true);
    try {
      // Host-side method handled by the VS Code extension: kills and respawns
      // the Python subprocess so edits to scistack_gui server code AND the
      // user's pipeline module are picked up.
      await callBackend("restart_python");
    } catch (err) {
      console.error("Restart failed:", err);
    } finally {
      setRestarting(false);
    }
  }, []);

  // Fetches /api/info and branches the whole app on db_loaded. Passed to
  // ProjectBootstrapWizard as onReady so a successful create/open flips
  // straight into the normal DAG shell without a page reload — the backend
  // db._db singleton is just a swappable module global (scistack_gui/db.py),
  // so re-fetching here is all that's needed once the wizard's POST lands.
  const refreshInfo = useCallback(() => {
    callBackend("get_info")
      .then((d) => {
        const info = d as InfoResponse;
        if (info.db_loaded === false) {
          setDbLoaded(false);
          return;
        }
        setDbLoaded(true);
        setDbName(info.db_name ?? "");
        setStartupErrors(info.startup_errors ?? []);
      })
      .catch(console.error);
  }, []);

  useEffect(() => {
    refreshInfo();
  }, [refreshInfo]);

  // A restarted server may be a different database (or the same one with a
  // changed schema), and this panel's React state survives the swap because
  // of retainContextWhenHidden. Re-ask rather than keep what we had: a
  // header showing a database the backend is not serving is the 2026-09-22
  // bug, and it was invisible precisely because nothing ever re-fetched.
  useEffect(
    () =>
      addNotificationHandler((msg) => {
        if (msg.method === "db_changed") refreshInfo();
      }),
    [refreshInfo]
  );

  // Only fetch schema/etc. once a project is actually open — before that,
  // every other endpoint 500s on the missing db singleton (harmless, but
  // noisy, and there's nothing to render yet regardless).
  useEffect(() => {
    if (!dbLoaded) return;
    const fetchSchema = () =>
      callBackend("get_schema")
        .then((d) => setSchema(d as { keys: string[] }))
        .catch(console.error);
    fetchSchema();
    // The keys can change while the project is open (SchemaKeysDialog):
    // ask again rather than keep the startup answer.
    const onChanged = () => {
      console.debug("[schema-keys] keys changed; re-fetching the header's schema");
      fetchSchema();
    };
    window.addEventListener(SCHEMA_KEYS_CHANGED_EVENT, onChanged);
    return () => window.removeEventListener(SCHEMA_KEYS_CHANGED_EVENT, onChanged);
  }, [dbLoaded]);

  // Phase 8: any blocking startup error pauses the whole UI.
  const blockingErrors = startupErrors.filter((e) => e.blocking);

  if (dbLoaded === false) {
    return <ProjectBootstrapWizard onReady={refreshInfo} />;
  }

  if (dbLoaded === null) {
    return null;
  }

  return (
    <RunLogProvider>
      <NodeFailuresProvider>
      <StepViewProvider>
      <SelectedNodeProvider>
        <SidebarSelectionProvider>
        <ScopeProvider>
          <PlanRunProvider>
          <ClipboardProvider>
            <div style={styles.root}>
              <ReactFlowProvider>
                <div style={styles.body}>
                  {!isVSCodeMode && leftResize.open && (
                    <>
                      <div
                        ref={leftResize.panelRef}
                        style={{ ...styles.leftPanel, ...leftResize.widthStyle }}
                      >
                        <button
                          type="button"
                          style={styles.leftToggle}
                          onClick={leftResize.toggle}
                          title="Hide the left panel"
                          data-testid="left-panel-toggle"
                        >
                          «
                        </button>
                        <SidePanel host={sideHost} />
                      </div>
                      <ResizeHandle {...leftResize.handleProps} />
                    </>
                  )}
                  {!isVSCodeMode && !leftResize.open && (
                    <button
                      type="button"
                      style={{ ...styles.collapsedStrip, borderRight: "1px solid #2a2a4a" }}
                      onClick={leftResize.toggle}
                      title="Show the left panel (Pipelines, Runs, Data, Steps)"
                      data-testid="left-panel-toggle"
                    >
                      »
                    </button>
                  )}
                  <div style={styles.dagArea}>
                    <header style={styles.header}>
                      <span style={styles.title}>SciStack</span>
                      <span style={styles.separator}>|</span>
                      <span style={styles.dbName}>{dbName || "loading…"}</span>
                      <button
                        style={styles.refreshCodeBtn}
                        onClick={handleRefreshCode}
                        disabled={refreshingCode || restarting}
                        title="Re-import your Python/MATLAB files to pick up edits. If that is not enough, ⋯ → Restart Python"
                      >
                        {refreshingCode ? "Refreshing…" : "🔄 Refresh Code"}
                      </button>
                      <button
                        style={styles.reportBtn}
                        onClick={handleReport}
                        disabled={reporting}
                        title="Write the endpoint report (figures + stats with provenance) and open it"
                      >
                        {reporting ? "Writing…" : "📄 Report"}
                      </button>
                      <button
                        style={styles.pathsBtn}
                        onClick={() => openDataView()}
                        data-testid="data-view-button"
                        disabled={schema.keys.length === 0}
                        title="What data you have: every location, every variable in pipeline order, what is there and why, and where subjects drop out"
                      >
                        ▦ Data
                      </button>
                      {SHOW_LEGACY_DATA_ENTRIES && (
                        <>
                          <button
                            style={styles.pathsBtn}
                            onClick={() => setInventoryOpen(true)}
                            disabled={schema.keys.length === 0}
                            title="Which schema-key combinations have no data"
                          >
                            📋 Inventory
                          </button>
                          <button
                            style={styles.pathsBtn}
                            onClick={() => setCoverageOpen(true)}
                            data-testid="coverage-button"
                            disabled={schema.keys.length === 0}
                            title="Which variables have which subjects (or any key), in pipeline order, with where data drops out"
                          >
                            ✅ Coverage
                          </button>
                        </>
                      )}
                      <SchemaKeysButton />
                      <HeaderMoreMenu
                        buttonStyle={styles.pathsBtn}
                        restarting={restarting}
                        onRestart={handleRestart}
                        onOpenPaths={() => openPaths()}
                      />
                      {schema.keys.length > 0 && (
                        <span style={styles.schemaKeys}>
                          schema: [{schema.keys.join(", ")}]
                        </span>
                      )}
                    </header>
                    <HypothesisTabs />
                    <OnCanvas otherwise={<NoCanvas />}>
                      <Breadcrumb />
                      <div style={styles.canvasWrap}>
                        <PipelineDAG />
                      </div>
                      <StepPanel />
                    </OnCanvas>
                  </div>
                  <OnCanvas>
                    {sidebarResize.open ? (
                      <ResizeHandle {...sidebarResize.handleProps} />
                    ) : (
                      <button
                        type="button"
                        style={{ ...styles.collapsedStrip, borderLeft: "1px solid #2a2a4a" }}
                        onClick={sidebarResize.toggle}
                        title="Show the right panel (add nodes, settings of the selected node)"
                        data-testid="right-panel-show"
                      >
                        «
                      </button>
                    )}
                    {/* Hidden, not unmounted: a half-typed setting is still
                        there when the panel comes back. */}
                    <div
                      ref={sidebarResize.panelRef}
                      data-testid="right-panel"
                      style={{
                        ...styles.sidebar,
                        ...sidebarResize.widthStyle,
                        ...(sidebarResize.open ? null : { display: "none" }),
                      }}
                    >
                      <button
                        type="button"
                        style={styles.rightToggle}
                        onClick={sidebarResize.toggle}
                        title="Hide the right panel (or drag its edge past the minimum)"
                        data-testid="right-panel-hide"
                      >
                        »
                      </button>
                      <div style={styles.sidebarBody}>
                        <Sidebar />
                      </div>
                    </div>
                  </OnCanvas>
                </div>
              </ReactFlowProvider>
              <PipelineRunController />
              <RemedyDialog />
              {pathsOpen && <PathsPopup section={pathsSection} onClose={() => setPathsOpen(false)} />}
              {inventoryOpen && (
                <InventoryPopup schemaKeys={schema.keys} onClose={() => setInventoryOpen(false)} />
              )}
              {coverageOpen && (
                <CoveragePopup schemaKeys={schema.keys} onClose={() => setCoverageOpen(false)} />
              )}
              {dataViewRequest && (
                <DataViewPopup request={dataViewRequest} onClose={() => setDataViewRequest(null)} />
              )}
              {blockingErrors.length > 0 && (
                <StartupErrorDialog errors={blockingErrors} />
              )}
            </div>
          </ClipboardProvider>
          </PlanRunProvider>
        </ScopeProvider>
        </SidebarSelectionProvider>
      </SelectedNodeProvider>
      </StepViewProvider>
      </NodeFailuresProvider>
    </RunLogProvider>
  );
}

/** Its children only while a pipeline is on screen: they all act on a canvas. */
function OnCanvas({ children, otherwise = null }: { children: ReactNode; otherwise?: ReactNode }) {
  const { breadcrumb } = useScope();
  return <>{breadcrumb.length > 0 ? children : otherwise}</>;
}

/** The start screen, once the list has said there is nothing to show; before
 *  that, nothing, or why the list could not be read. */
function NoCanvas() {
  const { pipelines, pipelinesError } = useScope();
  if (pipelines) return <StartScreen newProject={pipelines.new_project} />;
  if (!pipelinesError) return null;
  return <p style={{ padding: 24, color: "#f87171" }}>Could not read the pipelines: {pipelinesError}</p>;
}

/**
 * Blocking modal shown when the backend reports a startup-time error
 * marked blocking. There's no dismiss button on purpose — the user needs
 * to fix the problem and restart the project.
 */
function StartupErrorDialog({ errors }: { errors: StartupError[] }) {
  return (
    <div style={modalStyles.overlay} role="alertdialog" aria-modal="true">
      <div style={{ ...modalStyles.dialog, border: "1px solid #ff4d4f" }}>
        <div style={{ ...modalStyles.dialogTitle, color: "#ff4d4f" }}>
          Project failed to open cleanly
        </div>
        {errors.map((err, i) => (
          <div key={`${err.kind}-${i}`} style={{ marginBottom: 16 }}>
            <div style={styles.startupDialogMessage}>{err.message}</div>
            {err.details && (
              <pre style={styles.startupDialogDetails}>{err.details}</pre>
            )}
          </div>
        ))}
        <div style={styles.startupDialogFooter}>
          Fix the problem above, then restart the SciStack project to
          continue.
        </div>
      </div>
    </div>
  );
}

