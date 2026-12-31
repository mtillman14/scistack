/**
 * VS Code's theme variables for pages that have none: the browser GUI's left
 * panel, and the start screen, which is dark like the canvas in both GUIs.
 * The values are the canvas's own palette (App.tsx).
 */

import type { CSSProperties } from 'react'

export const BROWSER_THEME = {
  '--vscode-foreground': '#ccc',
  '--vscode-sideBar-background': '#12122a',
  '--vscode-font-family': 'inherit',
  '--vscode-font-size': '12px',
  '--vscode-panel-border': '#2a2a4a',
  '--vscode-focusBorder': '#7c7cff',
  '--vscode-dropdown-background': '#1a1a2e',
  '--vscode-dropdown-foreground': '#ccc',
  '--vscode-dropdown-border': '#3a3a5a',
  '--vscode-button-background': '#2a2a4a',
  '--vscode-button-foreground': '#ccc',
  '--vscode-badge-background': '#2a2a4a',
  '--vscode-badge-foreground': '#ccc',
  '--vscode-testing-iconPassed': '#6be16b',
  '--vscode-testing-iconFailed': '#e06060',
} as CSSProperties
