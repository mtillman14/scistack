/**
 * Results of more than one save at one place (scidb `provenance.mixed`): the
 * sentence, and the button that deletes all but each place's newest save.
 * Shown by the Step view, where a step's "⚠ mixed" chip leads, and by the
 * Data view, for the variables it was opened on.
 */

import { planAndDelete } from './CellPane'
import type { Column } from './dataView'
import { styles } from './dataViewStyles'

export default function Leftovers({ columns, onDeleted }: { columns: Column[]; onDeleted: () => void }) {
  const remove = async (variable: string, mixed: NonNullable<Column['mixed']>) => {
    const done = await planAndDelete(
      `${variable} left over at ${mixed.places} place(s), keeping the newest save (${mixed.keeps.join(', ')})`,
      { variable, record_ids: mixed.leftover_ids }, 'left over from an earlier run')
    if (done) onDeleted()
  }
  return columns.map(({ variable, mixed }) => mixed && (
    <div key={variable} style={styles.mixedLine} data-testid="mixed-line">
      <span>⚠ {mixed.notes.join(' ')}</span>
      <button
        type="button"
        style={{ ...styles.action, ...styles.danger }}
        title={`Keeps the newest save at each place (${mixed.keeps.join(', ')}) and deletes the rest, with everything computed from it. Shows what goes first.`}
        onClick={() => { void remove(variable, mixed) }}
      >Delete leftovers…</button>
    </div>
  ))
}
