/**
 * The data preview's shapes and text. The content is the backend's
 * (`scidb.inspect.preview`, handler `get_data_preview`); nothing here decides
 * what a column holds.
 */

export * from './previewCells'

/** Opens the popup from anywhere (PipelineDAG mounts it and listens). */
export const OPEN_DATA_PREVIEW_EVENT = 'scistack:open-data-preview'

export interface DataPreviewTarget {
  variable: string
  /** An input port's picked columns; none means every column. */
  columns?: string[]
  /** The input's derived-key filter, {key: the value kept}. */
  keep?: Record<string, string>
  /** The input port it was opened from, for the title. */
  param?: string
  /** Open already narrowed to this location (a data view cell); the user can
   *  still widen it with the key pickers. */
  location?: Record<string, string>
}

export function openDataPreview(target: DataPreviewTarget): void {
  window.dispatchEvent(new CustomEvent(OPEN_DATA_PREVIEW_EVENT, { detail: target }))
}
