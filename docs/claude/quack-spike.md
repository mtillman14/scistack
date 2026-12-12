# Quack server-mode spike (G1): run on Windows, not adopted for now

Status as of 2026-12-11: **works except bound parameters, which fail in
every form** (see "Third run" and "Verdict"). Earlier status, 2026-12-07: the sandbox
extension, so none of the four questions below has an answer yet. This page
records what was tried, what is open, and a probe script to run on a machine
with network access (the user's Mac). Nothing here is verified Quack
behaviour; the function and URL names come from the plan
(`.claude/plan-duckdb-owned-state.md`, C6) and must be checked against the
real extension.

## First run on Windows (2026-12-11, user's machine, DuckDB 2.0.1)

The probe below was run once. Verified:

- `INSTALL quack` / `LOAD quack` work on Windows.
- `CALL quack_serve()` works on a connection that already has the file open,
  and returns one row: `('quack:localhost', 'http://localhost:9494', <token>)`.
  So the transport is HTTP on localhost, default port 9494, and a token is
  generated per serve.
- `ATTACH 'quack:localhost' AS p` without the token fails with
  `Could not find a Quack authentication token`. Every later step of the
  probe failed for that reason, so read-write attach, throughput, conflicts
  and server death are **still unanswered**.
- Functions that exist: `quack_serve` (two overloads), `quack_stop`,
  `quack_server_list`, `quack_active_connections`, `quack_query`,
  `quack_cancel`, `quack_check_token`, `quack_generate_keys`. Settings
  include `quack_enable_reconnects`, `quack_default_heartbeat_timeout`,
  `quack_server_max_connections`.

Not evidence: the probe's "direct open while served" step succeeded, but it
ran in the serving process, where a second `duckdb.connect(file)` shares the
already-open database. It says nothing about another process.

## Second run on Windows (2026-12-11, same machine)

Verified, with the server and clients on one machine:

- **Attach syntax.** Both work and are read-write:
  `ATTACH 'quack:localhost' AS p (TOKEN '<token>')`, or
  `CREATE SECRET (TYPE quack, TOKEN '<token>')` then `ATTACH 'quack:localhost' AS p`.
- **`quack_serve` parameters:** `listen_uri`, `disable_ssl`, `ssl_cert_file`,
  `ssl_key_file`, `allow_other_hostname`, `token`, `secret`,
  `create_secret_if_not_exists`. The token can be chosen by the server.
- **A second process cannot open a served file directly.** It gets the usual
  Windows lock error naming the serving PID. A client must attach; there is
  no automatic fallback.
- **Transactions are forwarded:** `begin` / insert / `rollback` left no row.
- **Bulk transfer is about 2x a direct file, and small in absolute terms:**
  200k small rows 0.08 s vs 0.04 s; 50 MB of blobs 0.57 s vs 0.31 s; reading
  the 50 MB back 0.27 s. (Row counts were not checked afterwards.)
- **BLOCKER until explained: bound parameters failed.**
  `insert into p.t values (?, ?)` with parameters, through `execute` and
  `executemany`, raised `Invalid Input Error: Values were not provided for
  the following parameters: 1, 2`. scidb and the GUI pass parameters in
  roughly 240 statements, all through `sciduckdb/connection.py`.
- Each failing statement took about 65 ms with two clients running. Whether
  a successful single statement costs that much is unmeasured.

Still unanswered: write conflicts (the writer test died on the parameter
error before its update ran), per-statement latency, server death.
The third run below answers them.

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

## Third run on Windows (2026-12-11, same machine)

Server in a child process, clients attached with the `TOKEN` option.

- **Bound parameters fail in every form** against an attached Quack
  catalog: `?`, `$1`, named `$i`, in SELECT / INSERT / UPDATE / DELETE,
  through `execute` and `executemany`, qualified (`p.t`) and unqualified
  after `USE p`. Always `Values were not provided for the following
  parameters`. A web search points at upstream issue duckdb/duckdb-quack
  #323 (placeholders pushed to the remote without their values), open and
  unfixed as far as the search showed; the issue page itself was not read.
  2.0.1 was the newest `duckdb` on PyPI on this date.
- `USE p` works, and unqualified table names then resolve to the server.
- Inserting from a registered pandas DataFrame works
  (`insert into p.t select * from df_view`).
- **Latency, one client, literal SQL:** 6.2 ms per single-row insert,
  4.9 ms per small select, 5.5 ms per one-row update. A direct file did a
  single-row parameterised insert in about 1.3 ms in the second run.
- **Conflicts:** two processes, 300 iterations each. Appends never
  conflicted (300 + 300 rows landed). Updates of the same row aborted 5
  times in 600 (`TransactionContext Error: Conflict on update!`), and the
  counter ended at 595: an aborted update is lost unless the caller retries.
- **Server killed mid-transaction:** the client's next statement and its
  `commit` both fail with `IO Error: Failed to send message ... Could not
  connect to server`. Reopening the file directly afterwards showed all 902
  committed rows and none of the 1000 uncommitted ones.

## Verdict (2026-12-11)

**Not adopted for now.** Everything needed works on Windows except bound
parameters, and scidb plus the GUI pass parameters in roughly 240
statements. The ways around it are each worse than the problem:

- Rendering values into the SQL text inside `sciduckdb/connection.py` makes
  sciduckdb the owner of literal escaping for every type it stores,
  including large blobs.
- `quack_query(uri, query, ...)` is stateless and also takes a plain string.

Revisit when the parameter failure is fixed upstream. Re-check with:

```python
import duckdb
s = duckdb.connect("recheck.duckdb")
s.execute("LOAD quack")
s.execute("create or replace table t(i int, s varchar)")
uri, http, token = s.execute("CALL quack_serve()").fetchone()
c = duckdb.connect()
c.execute("LOAD quack")
c.execute(f"ATTACH '{uri}' AS p (TOKEN '{token}')")
c.execute("insert into p.t values (?, ?)", [1, "x"])
print(duckdb.__version__, c.execute("select * from p.t where i = ?", [1]).fetchall())
```

If that prints a row, the design questions still open are:

1. **No GUI running.** A script must work alone. A second process cannot
   open a served file, so `connect_file` would have to attach when a server
   exists and open the file otherwise, and something must decide what
   happens when a script holds the file and the GUI starts afterwards.
2. **Where clients find the port and token.** `quack_serve` accepts a
   `token` and a `listen_uri`; two open databases need two ports.
3. **Retry on `Conflict on update!`** for same-row updates.
4. **5 to 6 ms per statement** for clients, against a MATLAB `for_each`
   that issues many small statements.
5. **A dead server** fails every client statement; `quack_enable_reconnects`
   exists (default false) and is untested.
6. **Offline lab machines:** the extension is downloaded on `INSTALL`.
