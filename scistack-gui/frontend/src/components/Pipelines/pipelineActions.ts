/**
 * Everything the user can do to a top-level pipeline: new, copy, rename,
 * describe, export, import, open, close. The one owner in the browser code;
 * the left panel's list, the start screen and the tab strip call these.
 *
 * None of them keeps or updates a list: the server answers a change with
 * `pipelines_changed` and every list reads again (usePipelineList.ts). An
 * action that makes a pipeline returns which one, so the caller can show it.
 */

import { callBackend, isVSCodeMode } from '../../api'
import { showMessage } from '../dialogs'
import { importNotes, newPipelineStep, type ImportReply, type PipelineListReply } from './pipelinesCore'

export interface Made {
  pipeline_id: string
  name: string
}

const list = () => callBackend('list_hypotheses') as Promise<PipelineListReply>

export async function setPipelineOpen(pipeline_id: string, open: boolean, source: string): Promise<void> {
  await callBackend('set_pipeline_open', { pipeline_id, open, source })
}

export async function newPipeline(name: string): Promise<Made> {
  const step = newPipelineStep(await list())
  if (step !== 'create') {
    console.info(`[pipelines] new project: '${name}' names its empty first pipeline`)
    await renamePipeline(step.rename, name)
    return { pipeline_id: step.rename, name }
  }
  return await callBackend('create_hypothesis', { name }) as Made
}

export async function copyPipeline(pipeline_id: string, name: string): Promise<Made> {
  const r = await callBackend('duplicate_hypothesis', { pipeline_id, name }) as { pipeline_id: string }
  return { pipeline_id: r.pipeline_id, name }
}

export async function renamePipeline(pipeline_id: string, name: string): Promise<void> {
  await callBackend('rename_pipeline', { pipeline_id, name })
}

export async function describePipeline(pipeline_id: string, description: string): Promise<void> {
  await callBackend('update_hypothesis', { pipeline_id, research_question: description })
}

/** The browser also downloads the file; a VS Code webview cannot, so there the
 *  message with the written path is all. */
function download(name: string, extension: string, text: string, type: string): void {
  if (isVSCodeMode) return
  const url = URL.createObjectURL(new Blob([text], { type }))
  const a = document.createElement('a')
  a.href = url
  a.download = `${name.replace(/[^\w.-]+/g, '_')}.${extension}`
  a.click()
  URL.revokeObjectURL(url)
}

/** A file for another SciStack user: the steps and settings, never data. */
export async function exportToShare(pipeline_id: string, name: string): Promise<void> {
  const r = await callBackend('export_pipeline', { pipeline_id }) as { path: string; document: unknown }
  download(name, 'json', JSON.stringify(r.document, null, 2), 'application/json')
  void showMessage(`Exported '${name}' to:\n${r.path}`)
}

/** A standalone script; the backend picks Python or MATLAB from the steps. */
export async function exportAsCode(pipeline_id: string, name: string): Promise<void> {
  const r = await callBackend('export_pipeline_code', { pipeline_id }) as {
    path: string; language: 'python' | 'matlab'; script: string; warnings: string[]
  }
  download(name, r.language === 'matlab' ? 'm' : 'py', r.script, 'text/plain')
  const skipped = r.warnings.length > 0
    ? `\n\n${r.warnings.length} step(s) skipped (see comments in the script):\n${r.warnings.join('\n')}`
    : ''
  void showMessage(`Exported '${name}' (${r.language}) to:\n${r.path}${skipped}`)
}

export async function importPipeline(file: File, open: boolean): Promise<Made> {
  let document: unknown
  try {
    document = JSON.parse(await file.text())
  } catch {
    throw new Error('Not a pipeline export file (invalid JSON)')
  }
  if (typeof document !== 'object' || document === null || Array.isArray(document)) {
    throw new Error('Not a pipeline export file (not a JSON object)')
  }
  const before = await list()
  const r = await callBackend('import_pipeline', { document: document as Record<string, unknown>, open }) as ImportReply
  const step = newPipelineStep(before)
  if (step !== 'create' && step.rename !== r.pipeline_id) {
    // As with "+ New": no stray empty `main` tab beside what was imported.
    await setPipelineOpen(step.rename, false, 'import into a new project')
  }
  const notes = importNotes(r)
  if (notes) void showMessage(notes)
  const made = (await list()).hypotheses.find(h => h.pipeline_id === r.pipeline_id)
  return { pipeline_id: r.pipeline_id, name: made?.name ?? r.pipeline_id }
}
