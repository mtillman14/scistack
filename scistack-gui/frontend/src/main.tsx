import { StrictMode } from 'react'
import { createRoot } from 'react-dom/client'
import App from './App'
import { type PlotViewConfig } from './PlotRoot'
import Studio from './components/Studio/Studio'
import { type StatViewConfig } from './components/StatStudio/StatStudio'
import ClientErrorBoundary from './components/ClientErrorBoundary'
import { DialogHost } from './components/dialogs'
import { callBackend } from './api'
import { reportBundleBuild } from './bundleBuild'
import { DEFAULT_PLOT_THEME, plotThemeVars } from './components/PlotStudio/plotTheme'
import SidePanel from './sidePanel/SidePanel'
import { vscodeSideHost } from './sidePanel/sideHost'

/**
 * One bundle, three roots. The extension opens the Plot Studio in its own
 * editor tab and marks that webview with an injected `window.__SCISTACK_VIEW__`
 * (extension/src/plotPanel.ts); the Activity Bar panel is marked
 * `{view: 'side'}` (extension/src/sidePanel.ts). A second vite target would
 * double the build for one component, and the views share the whole
 * api/transport layer anyway.
 */
declare global {
  interface Window {
    __SCISTACK_VIEW__?: PlotViewConfig | StatViewConfig | { view: 'side' }
  }
}

const view = window.__SCISTACK_VIEW__

// Once per webview, before the first render: which bundle this is, so
// scistack.log can say which frontend a panel ran (bundleBuild.ts).
reportBundleBuild(
  view?.view === 'plot' || view?.view === 'stat' ? 'plot' : view?.view === 'side' ? 'side' : 'pipeline',
  callBackend,
)

// The Plot Studio's colour tokens, on the page root in the default (dark)
// palette. The studio overrides them on its own root with the chosen mode; this
// is for the pieces reused OUTSIDE it — the canvas's SchemaLocationPicker, the
// provenance panel's VariantDagPopup — which would otherwise resolve every
// `var(--ps-…)` to nothing. See components/PlotStudio/plotTheme.ts.
for (const [name, value] of Object.entries(plotThemeVars(DEFAULT_PLOT_THEME))) {
  document.documentElement.style.setProperty(name, value)
}

createRoot(document.getElementById('root')!).render(
  <StrictMode>
    {/* Outermost, so a render crash anywhere shows itself and reaches
        scistack.log instead of blanking the webview. */}
    {view?.view === 'side' ? (
      <ClientErrorBoundary where="side panel">
        <SidePanel host={vscodeSideHost} />
      </ClientErrorBoundary>
    ) : view?.view === 'plot' || view?.view === 'stat' ? (
      <ClientErrorBoundary where="Studio tab">
        <Studio initial={view} />
      </ClientErrorBoundary>
    ) : (
      <ClientErrorBoundary where="pipeline view">
        <App />
      </ClientErrorBoundary>
    )}
    {/* Draws askConfirm / askText / showMessage: a webview has no native dialogs. */}
    <DialogHost />
  </StrictMode>
)
