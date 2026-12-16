/**
 * Open a source file in the editor: one implementation for every panel that
 * links to code (the canvas, dagPanel.ts; a Plot Studio tab, plotPanel.ts).
 */

import * as vscode from 'vscode';
import type { LogSink } from './sessionCore';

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
export async function revealInEditor(
  params: { file?: string; line?: number },
  log: LogSink,
): Promise<{ ok: boolean; error?: string }> {
  const { file, line } = params;
  log.appendLine(`reveal_in_editor: file=${file} line=${line}`);
  if (!file) return { ok: false, error: 'No file path provided.' };

  const uri = buildFileUri(file);
  log.appendLine(`reveal_in_editor: resolved uri=${uri.toString()}`);

  let doc: vscode.TextDocument;
  try {
    doc = await vscode.workspace.openTextDocument(uri);
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    log.appendLine(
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
    log.appendLine(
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
function buildFileUri(file: string): vscode.Uri {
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
