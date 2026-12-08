/**
 * Tests for ForeignWrites — run with `npm test` in extension/.
 *
 * GitHub #23: every GUI write refreshed the canvas twice, once from the
 * server's own dag_updated and again ~2 s later from the .duckdb watcher.
 * The decision now reads the commit log (G2), not the clock.
 */

import { test } from 'node:test';
import * as assert from 'node:assert';
import { DbRevision, ForeignWrites } from './ownWrites';

function rev(revision: number | null, foreign: number | null, writer = 'matlab'): DbRevision {
  return {
    revision,
    writer: revision === null ? null : 'gui',
    pid: revision === null ? null : 100,
    foreign_revision: foreign,
    foreign_writer: foreign === null ? null : writer,
    foreign_pid: foreign === null ? null : 200,
  };
}

test('a GUI write alone does not refresh', () => {
  const fw = new ForeignWrites();
  fw.noteDrawn(rev(5, 3));
  // The server committed revisions 6 and 7; the newest foreign one is still 3.
  const d = fw.decide(rev(7, 3));
  assert.equal(d.refresh, false);
  assert.match(d.reason, /own write/);
});

test('a GUI write followed by an external write still refreshes', () => {
  const fw = new ForeignWrites();
  fw.noteDrawn(rev(5, 3));
  // GUI wrote 6, a script wrote 7, the GUI wrote 8: the latest row is the GUI's.
  const d = fw.decide(rev(8, 7, 'script'));
  assert.equal(d.refresh, true);
  assert.match(d.reason, /seen=7/);
  assert.match(d.reason, /last drawn=3/);
  assert.match(d.reason, /writer script/);
  assert.equal(fw.lastDrawn, 7);
  // The same state again is nothing new.
  assert.equal(fw.decide(rev(8, 7)).refresh, false);
});

test('no baseline yet: any foreign write refreshes once', () => {
  const fw = new ForeignWrites();
  assert.equal(fw.decide(rev(4, 2)).refresh, true);
  assert.equal(fw.decide(rev(4, 2)).refresh, false);
});

test('no foreign row at all (only this server ever wrote) does not refresh', () => {
  const fw = new ForeignWrites();
  assert.equal(fw.decide(rev(9, null)).refresh, false);
});

test('a database without a commit log reads as nothing to refresh', () => {
  const fw = new ForeignWrites();
  fw.noteDrawn(rev(null, null));
  assert.equal(fw.lastDrawn, 0);
  assert.equal(fw.decide(rev(null, null)).refresh, false);
});
