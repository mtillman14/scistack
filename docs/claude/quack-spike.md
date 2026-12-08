# Quack server-mode spike (G1): BLOCKED, probe ready

Status as of 2026-12-07: **not run.** The sandbox cannot download the
extension, so none of the four questions below has an answer yet. This page
records what was tried, what is open, and a probe script to run on a machine
with network access (the user's Mac). Nothing here is verified Quack
behaviour; the function and URL names come from the plan
(`.claude/plan-duckdb-owned-state.md`, C6) and must be checked against the
real extension.

## What was tried

Throwaway `duckdb.connect()` (DuckDB 2.0.1, linux_arm64), via `wtpy.sh`:

```
INSTALL quack
IO Error: Failed to download extension "quack" at URL
"http://extensions.duckdb.org/v2.0.1/linux_arm64/quack.duckdb_extension.gz"
Extension "quack" is an existing extension.   (ERROR Could not establish connection)
```

`duckdb_extensions()` lists `quack` (installed=false, loaded=false), so the
name is right for 2.0.1 and only the download is blocked. The extension
repository is unreachable, so nothing further could be probed. Windows is
untestable here regardless.

## Open questions

1. Can the GUI backend `quack_serve` the project file while MATLAB (through
   `py.scidb`) and a terminal script connect with `ATTACH 'quack:...'`?
   Also: exact serve/attach syntax, auth/port/socket options, whether
   ATTACH is read-write, and whether a second `duckdb.connect(file)` is
   still refused while served.
2. Write throughput for a large `for_each` save over the connection,
   compared with a direct file connection.
3. Behaviour when the server dies mid-write: client error text, whether the
   open transaction is lost, file state after restart (WAL replay).
4. Windows: does it install and serve there at all.

If it works, it could retire: per-request open/close and the connection
policy (`runtime/db.py`); lock-error text parsing and retry;
`external_db_access` and the sidecar hand-off; refresh deferral during
MATLAB runs; the lock-holder PID probe.

## Probe script

Save as `tmp.py` and run `python tmp.py` (Python 3 with `duckdb` 2.0.1). The
serve/attach calls are guesses; the script prints every error instead of
stopping, so paste the full output back. If `quack_serve` is not the
function name, check `select function_name from duckdb_functions() where
function_name ilike '%quack%'` (printed by the script).

```python
import os, subprocess, sys, tempfile, time, duckdb

d = tempfile.mkdtemp()
db = os.path.join(d, "proj.duckdb")

def step(label, fn):
    try:
        r = fn()
        print("OK  ", label, r if r is not None else "")
        return r
    except Exception as e:
        print("ERR ", label, "->", str(e)[:600])

server = duckdb.connect(db)
step("install", lambda: server.execute("INSTALL quack"))
step("load", lambda: server.execute("LOAD quack"))
step("functions", lambda: server.execute(
    "select function_name from duckdb_functions() "
    "where function_name ilike '%quack%'").fetchall())
step("settings", lambda: server.execute(
    "select name from duckdb_settings() where name ilike '%quack%'").fetchall())
server.execute("create table t(i int, s varchar)")

# Q1: serve, then attach from this process, a subprocess, and a direct open.
step("serve", lambda: server.execute("CALL quack_serve()").fetchall())  # adjust args
URL = "quack:localhost"  # adjust to what serve reports

child = (
    "import duckdb,sys;c=duckdb.connect();c.execute('INSTALL quack');"
    "c.execute('LOAD quack');c.execute(\"ATTACH '%s' AS p\");"
    "c.execute(\"insert into p.t values (1,'child')\");"
    "print(c.execute('select count(*) from p.t').fetchall())" % URL
)
step("attach from subprocess", lambda: subprocess.run(
    [sys.executable, "-c", child], capture_output=True, text=True, timeout=60))
step("direct open while served", lambda: duckdb.connect(db).execute(
    "select count(*) from t").fetchall())

# Q2: throughput, 200k rows in 2k-row batches, over quack vs direct.
rows = [(i, "x" * 20) for i in range(2000)]
def bulk(con, prefix):
    t = time.time()
    for _ in range(100):
        con.executemany(f"insert into {prefix}t values (?, ?)", rows)
    return round(time.time() - t, 2)
client = duckdb.connect(); client.execute("LOAD quack")
step("attach in-process", lambda: client.execute(f"ATTACH '{URL}' AS p"))
step("seconds over quack (200k rows)", lambda: bulk(client, "p."))
step("seconds direct (200k rows)", lambda: bulk(duckdb.connect(os.path.join(d, "d2.duckdb")) if False else server, ""))

# Q3: kill the server mid-write. Run server in a child, kill -9 it.
srv = (
    "import duckdb,time;c=duckdb.connect(%r);c.execute('LOAD quack');"
    "c.execute('CALL quack_serve()');print('up',flush=True);time.sleep(600)" % db
)
step("note", lambda: print("Q3: run the server as a child process, start a "
     "long insert from a client, kill -9 the child, record the client error, "
     "then reopen", db, "and count rows."))
print("db path:", db)
```

Q3 is deliberately a manual step: start the server from a separate terminal
(`python -c "<srv string>"`), start a client doing the 200k-row insert inside
`begin; ... commit;`, `kill -9` the server mid-insert, then record (a) the
client's exception text, (b) whether `duckdb.connect(db)` reopens, (c) the
row count. Repeat on Windows for Q4 (use `taskkill /F /PID`).

## Next step

Run the probe on the Mac, paste the output here, and replace this page's
status with findings. Only then decide whether any of the retirements above
is worth a work package.
