# Quickstart

<!-- Ground truth (tests/source win over prose). Every snippet below was run,
     in order, as one script against scidb on 2026-12-20 (scidb exports
     BaseVariable, configure_database, for_each). The second for_each logs
     "skip_computed: 3/3 combos skipped". get_provenance returns
     {function_name, function_hash, inputs, constants}.
     The old page used `scihist` / `scilineage` (@lineage_fcn, scihist.save);
     both packages are gone: for_each records lineage itself. -->

Go from raw data to a cached, provenance-tracked pipeline in a few minutes. This
uses `scidb`, which gives you typed storage, automatic lineage, and caching
together. (You can also enter lower — see
[Choosing Your Layer](getting-started/choosing-a-layer.md).)

## Install

SciStack is a set of packages installed in dependency order. See
[Installation](getting-started/installation.md) for the full setup; once done,
the imports below resolve.

## 1. Define variable types

A *variable* is a typed kind of result, defined as a `BaseVariable` subclass. For
scalars, numpy arrays, lists, dicts, and DataFrames you don't write any
serialization code:

```python
import numpy as np
from scidb import BaseVariable

class RawSignal(BaseVariable):
    schema_version = 1

class SignalPower(BaseVariable):
    schema_version = 1
```

`schema_version` stamps the variable's structure — bump it whenever its layout
changes. (See [Variables & Storage](concepts/variables.md).)

## 2. Configure the database

Declare where data lives and which metadata keys are your experiment's
*conditions*:

```python
from scidb import configure_database

db = configure_database("experiment.duckdb", ["subject", "session"])
```

## 3. Save and load by metadata

`save` returns a content-addressed `record_id`; `load` returns the value plus its
provenance metadata:

```python
RawSignal.save(np.sin(np.linspace(0, 2 * np.pi, 100)), subject=1, session="A")

raw = RawSignal.load(subject=1, session="A")
raw.data        # the numpy array
raw.record_id   # content-addressed id (same data + coords -> same id)
raw.metadata    # {"subject": 1, "session": "A"}
```

## 4. Process a batch, with lineage

Write the processing step as a plain function. `for_each` runs it across every
combination of conditions: it loads each input, calls the function, and saves
each output together with its lineage. First seed some more inputs:

```python
from scidb import for_each

def compute_power(signal):
    return float(np.mean(signal ** 2))

for s in (2, 3):
    RawSignal.save(np.random.randn(100), subject=s, session="A")

for_each(
    compute_power,
    inputs={"signal": RawSignal},
    outputs=[SignalPower],
    subject=[1, 2, 3],
    session=["A"],
)

SignalPower.load(subject=1, session="A").data   # 0.495
```

No loops, no manual bookkeeping. `for_each` prints a short narrative of the run
to the console, and writes `scistack.log` beside the database.

## 5. Ask what produced a result

```python
prov = db.get_provenance(SignalPower, subject=1, session="A")
prov["function_name"]   # "compute_power"
prov["inputs"]          # [{"record_id": ..., "param_name": "signal", "variable_type": "RawSignal"}]
prov["constants"]       # any literal parameters: {} here
```

## 6. Re-runs are cached

Run the exact same `for_each` again and nothing recomputes — every combination is
already current, so `compute_power` is never called:

```python
for_each(compute_power, inputs={"signal": RawSignal}, outputs=[SignalPower],
         subject=[1, 2, 3], session=["A"])   # all combos skipped
```

Change an input's data (giving it a new `record_id`) or edit the function, and
only the affected results recompute. (See [Computation Caching](concepts/caching.md).)

## Next steps

- [Choosing Your Layer](getting-started/choosing-a-layer.md) — enter at the level
  you need (`scifor` / `scidb`)
- [VO2 Max Walkthrough](guide/walkthrough.md) — a full example pipeline
- [Concepts](concepts/index.md) — how variables, lineage, caching, and hashing fit
  together
- [MATLAB Setup](matlab-setup.md) — the same workflow from MATLAB
