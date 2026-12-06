# Plan: pinned code versions must not change meaning after a delete

Status: built 2026-12-06 (Option A). Found while evaluating canvas
backups (rejected, see "Context").

## The suspected bug

A pin's selection can name a code version as an ordinal: `__code__.fn: "v2"`.
Ordinals are computed on every read by `provenance/query.py:function_versions`
(and `code_version_ordinals`, built on it), from the versions that still have
saved records: `_invocation JOIN _invocation_output JOIN _record_save`, ordered
by earliest save.

`variant_delete.delete_variant` removes `_invocation` and `_record_save` rows
(`store/variant_delete.py:708,717`). So deleting the v1 variant renumbers:

- old v2 becomes "v1", old v3 becomes "v2";
- a pin stored as `"v2"` now selects the old v3: different code, no warning;
- with one version left the code axis disappears entirely, and what an
  ordinal pin then matches is unknown;
- `restore_deleted` shifts the numbers back again.

Only delete and restore can trigger this. Supersession never deletes records.

Confirmed by `scidb/tests/test_pin_code_version_stability.py` (3 of 4 failed
before the fix: loads returned v3's or v1's code, and one pin was released).

## Steps

1. **Failing test first** (NOTE 2), `scidb/tests/test_variant_pins.py` or
   alongside it: three code versions of one function, pin v2, delete v1,
   assert that the default load still returns the records of the code that was
   v2. A second case: pin v2, delete v1 and v3, so one version is left. A third:
   restore v1, and the pin still means the same code.
2. **Logging:** INFO when a pin's selection names a code ordinal, logging the
   hash it resolved to, so a drift shows in `scistack-debug.log`.
3. **Fix** (choose after step 1 shows the exact failure):
   - **Option A (leaning):** pins store the function HASH. `pin_variant`
     translates `"vN"` to a hash on write. The default-record filter resolves the
     hash, and display maps the hash back to today's label. Only stored pins
     change. Selections passed around at runtime (plots, CLI) keep using labels,
     because they are resolved immediately and cannot go stale.
   - Option B: make ordinals never renumber. Rejected for now: no table that
     survives a delete records when each version first appeared, so this means a
     new table.
4. Update `docs/claude/variant-pins-and-deletion.md` (pin storage and the
   delete interaction).

## Out of scope

Pins with no `__code__` key follow new code after a body edit. That is by
design (a body edit supersedes, `function-version-variants.md`) and stays.

## Context: canvas backups were considered and not built

`_canvas_change` already keeps every GUI edit forever, with row diffs before
and after plus the bytes of files written (the entities TOML included), and
undo survives a restart (`docs/claude/undo-redo.md`). A separate backup store
would be a second owner of canvas history (NOTE 4). If restoring a canvas from
long ago is ever needed, the 80/20 version is "revert to here" in a list read
from `_canvas_change`, replaying undo with the existing conflict check.
