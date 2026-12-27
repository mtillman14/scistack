# One analysis on two tasks

Two tasks often need the same steps at different levels: 6MWT has several
trials per session, 5x STS has one recording and no trial number. In the GUI
each task is a tab, and the tab keeps them apart. In code, wrap each task's
calls in `within_key_scope`.

/// tab | Python

```python
import scidb
from scidb import for_each


def preprocess(keys):
    for_each(rename_fields, {"raw": RawEMG}, [RenamedEMG], **{k: [] for k in keys})
    for_each(filter_emg, {"emg": RenamedEMG}, [FilteredEMG], **{k: [] for k in keys})


with scidb.within_key_scope({"task": ["6MWT"]}):
    preprocess(["subject", "session", "task", "trial"])

with scidb.within_key_scope({"task": ["STS"]}):
    preprocess(["subject", "session", "task"])
```

///

/// tab | MATLAB

```matlab
py.scidb.store.key_scope.set_ambient('{"task": ["STS"]}');
scidb.for_each(@rename_fields, struct('raw', RawEMG()), {RenamedEMG()}, ...
    'subject', [], 'session', [], 'task', []);
py.scidb.store.key_scope.set_ambient(py.None);   % end of this task's calls
```

///

Both tasks' results stay current, each at its own level, and one plain
`RenamedEMG.load()` returns both.

## Why not just `task=["STS"]`?

A run at another level replaces the step's older results. Inside
`within_key_scope` it replaces only results of that task. Without it, the run
replaces them **everywhere**:

| The STS call | The 6MWT results afterwards |
|---|---|
| inside `within_key_scope({"task": ["STS"]})` | still current |
| `for_each(..., task=["STS"])` on its own | out of date: a plain load leaves them out |

The log warns when this happens:

```
[replaced] run ... saved only at task = STS, but had no Within, so results at task = 6MWT are now out of date too.
```

To put it right, run the 6MWT calls again inside their own `within_key_scope`.

The scripts the GUI exports already do this.
