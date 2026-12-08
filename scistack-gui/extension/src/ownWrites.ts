/**
 * Was a `.duckdb` change someone else's write? Ask the commit log.
 *
 * Since canvas-as-document the server writes layout and edges into the
 * `.duckdb`, then pushes `dag_updated` itself. The file watcher (session.ts)
 * sees the same write ~2 s later and used to push a SECOND refresh (GitHub
 * #23). Until 2026-12 the watcher guessed by timing: a change within 1 s of
 * the server's push was "its own". Every branch of that guess misfired
 * somewhere (flicker, double refreshes, placed nodes vanishing briefly).
 *
 * Now every committed write appends a row to the database's `_commit_log`
 * (sciduckdb.commit_log): a revision from a sequence, the writer kind (gui /
 * script / matlab) and the process id. The server's `get_db_revision` reports
 * the newest revision written by a process OTHER than itself. The rule is a
 * fact: refresh when that foreign revision moved past the one last drawn.
 *
 * vscode-free so `npm test` can run it.
 */

/** `get_db_revision`'s answer (scistack_gui/api/project.py). */
export interface DbRevision {
  revision: number | null;
  writer: string | null;
  pid: number | null;
  foreign_revision: number | null;
  foreign_writer: string | null;
  foreign_pid: number | null;
}

export interface RevisionDecision {
  refresh: boolean;
  /** One line for the session log: revision seen, last drawn, writer. */
  reason: string;
}

export class ForeignWrites {
  /** The newest foreign revision the canvas has drawn; undefined = no baseline yet. */
  private drawn: number | undefined;

  /** The newest foreign revision the canvas has drawn, for logs and tests. */
  get lastDrawn(): number | undefined {
    return this.drawn;
  }

  /**
   * The canvas now shows everything up to `rev` (it was just loaded or
   * refreshed): later changes are compared against it.
   */
  noteDrawn(rev: DbRevision): void {
    this.drawn = rev.foreign_revision ?? 0;
  }

  /** Whether a file change needs a canvas refresh, given the commit log now. */
  decide(rev: DbRevision): RevisionDecision {
    const seen = rev.foreign_revision;
    const text =
      `revision=${rev.revision ?? 'none'} (writer ${rev.writer ?? '?'}), ` +
      `foreign revision seen=${seen ?? 'none'} (writer ${rev.foreign_writer ?? '?'}, ` +
      `pid ${rev.foreign_pid ?? '?'}), last drawn=${this.drawn ?? 'none'}`;
    if (seen === null) {
      return { refresh: false, reason: `no write by another process in the commit log — ${text}` };
    }
    if (this.drawn !== undefined && seen <= this.drawn) {
      return { refresh: false, reason: `no new write by another process (own write) — ${text}` };
    }
    this.drawn = seen;
    return { refresh: true, reason: `another process wrote — ${text}` };
  }
}
