/**
 * What the canvas area shows when no pipeline is on screen: every one is
 * closed, or the project is brand new. ScopeContext decides when. The step
 * palette and settings are not shown with it, since they act on a canvas.
 */

import { BROWSER_THEME } from '../../sidePanel/panelTheme'
import RunsDock from '../RunsDock'
import PipelinesList from './PipelinesList'
import { showPipeline } from './showPipeline'

export default function StartScreen({ newProject }: { newProject: boolean }) {
  return (
    <div style={{ ...BROWSER_THEME, ...styles.root }} data-testid="start-screen">
      <div style={styles.column}>
        <h2 style={styles.title}>{newProject ? 'Start your first pipeline' : 'Open a pipeline'}</h2>
        <p style={styles.text}>
          {newProject
            ? 'A pipeline is a canvas of steps that read your data and save results. Name a new one, or import one you were given.'
            : 'Choose one below, make a new one, or import one you were given.'}
        </p>
        <PipelinesList current={null} show={showPipeline} source="start" />
      </div>
      {/* A run goes on when its tab is closed; its status stays in reach. */}
      <div style={styles.runs}><RunsDock /></div>
    </div>
  )
}

const styles: Record<string, React.CSSProperties> = {
  root: {
    position: 'relative',
    flex: 1,
    minHeight: 0,
    background: '#0f0f1e',
    color: '#ccc',
    fontSize: 13,
  },
  column: { height: '100%', boxSizing: 'border-box', overflowY: 'auto', padding: '48px max(24px, calc(50% - 260px)) 80px' },
  title: { margin: '0 0 6px', fontSize: 20, color: '#fff' },
  text: { margin: '0 0 18px', color: '#999' },
  runs: { position: 'absolute', left: 15, bottom: 15 },
}
