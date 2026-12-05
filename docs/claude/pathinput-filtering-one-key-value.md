# PathInput: pinning a schema key to one value with `key_regex`

## The need

Schema `[subject, session, task, trial]`, files at
`{subject}/{session}/{task}/{trial}.mat`, tasks `10MWT` and `6MWT`, and not
every subject has every task. A loader for 10MWT data should:

1. discover only 10MWT files,
2. still save every location with `task="10MWT"` (full-depth identity), and
3. never read red because 6MWT files are on disk, or because a subject has
   no 6MWT folder.

Several such loaders, one per task, often feed **the same function** and save
to **the same output variable**, so tasks can be compared side by side.
Separate variables per task are not an acceptable workaround.

## The answer: keep `{task}`, pin it with `key_regex`

```python
emg_10 = PathInput("{subject}/{session}/{task}/{trial}.mat",
                   key_regex={"task": "10MWT"}, name="emg_10MWT")
emg_6  = PathInput("{subject}/{session}/{task}/{trial}.mat",
                   key_regex={"task": "6MWT"},  name="emg_6MWT")
```

```toml
emg_10MWT = { template = "{subject}/{session}/{task}/{trial}.mat", key_regex = { task = '10MWT' } }
```

`(?:10MWT|6MWT)` pins to a set of values. No new feature was needed. Owner of
the matching: `PathInput._key_pattern` / `_segment_to_regex`
(`scifor/src/scifor/pathinput.py`); see [pathinput-key-regex.md](pathinput-key-regex.md)
for the pattern rule.

## Why each requirement holds

- **Only one task is discovered.** `key_regex` replaces the placeholder's
  default `[^/\\]+`. Each path segment is matched whole, so `10MWT` does not
  match `10MWT_old`; no `^`/`$` needed.
- **`task` stays in every location.** The capture is a real placeholder, so
  each discovered combo is `{subject, session, task, trial}`.
- **Tasks don't overwrite each other in one variable.** Their locations
  differ by `task`.
- **The canvas counts only claimed files.** The discovery gate
  (`_discovered_combos`, `scidb/provenance/state.py`) asks
  `pathinput_configs` (`scidb/provenance/locations.py`) for the PathInputs a
  loader ran with. That returns **one config per distinct stored spec**, and
  `PathInput.from_spec` keeps `key_regex`. So a loader run with both pinned
  PathInputs walks the disk twice, each walk claiming only its own task.
  Unclaimed files (another task, or a task never run) are not "missing".
- **Several PathInputs, one template.** Identity is the name alone
  (`to_key()` → `{"__type": "PathInput", "name": ...}`), so two PathInputs
  with identical templates and different `key_regex` are separate inputs.

## Pitfall: a literal segment instead of `{task}`

`{subject}/{session}/10MWT/{trial}.mat` finds the right files, but `10MWT` is
plain text: discovered combos have **no `task` key**. In a discovery-driven
run those combos drive iteration directly (`foreach_prepare.py`,
`base_combos = _discovered_combos`), so outputs land one level too high and
can't be told apart from another task's. Use the placeholder.

## Pitfall: an unpinned `{task}`

Plain `{task}` with `for_each(..., task=["10MWT"])` loads the right files, but
the stored PathInput claims every task folder, so the canvas reads the 6MWT
files as missing (red). The gate has no remembered grid (by design, see
`_discovery_gate`'s docstring); the alternatives are `key_regex` or a
reasoned exclusion.

## Rejected: a dedicated wrapper (`Fixed()`, `pin=`)

Considered 2026-12-05. `scidb.Fixed` already exists with another meaning
(load an input at a fixed location, `scifor/src/scifor/fixed.py`), and any
`pin={"task": "10MWT"}` would only translate to `key_regex`, yet need its own
path through TOML, GUI, MATLAB and the run command. One dict line didn't
justify a second surface for one concept (NOTE 4, grugbrain). The 80/20 is
documentation: the "Pin a key to one value" example in `docs/api/scifor.md`
and the `[path_inputs]` table in `docs/getting-started/project-files.md`.

## Diagnosing

- `pathinput_discover: N combo(s)` (INFO, scifor) per walk: a pinned
  PathInput should report only its task's file count.
- A zero-combo walk WARNs with the deepest failing segment and its compiled
  pattern (`_log_zero_result`): the first thing to read if a pinned task
  finds nothing (e.g. on-disk `10mwt` vs pattern `10MWT`).
- `pathinput node <fn>: <colour> (discovered=, should=, up_to_date=, missing=)`
  per config: see [pathinput-discovery-state.md](pathinput-discovery-state.md).

## Regression tests

`scidb/tests/test_pathinput_key_regex_task_filter.py`: pinned discovery keeps
`task`; `key_regex` survives `to_spec`/`from_spec`; two pinned PathInputs →
one function → one variable, side by side without overwrites; green after
one task and after both (including a subject lacking a task); one
`pathinput_configs` entry per pin; negative control: unpinned `{task}` reads
red for the other task.
