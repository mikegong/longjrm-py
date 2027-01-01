# CLAUDE.md

Guidance for Claude Code working in this repository. The README is the
authoritative user-facing reference (quickstart, config, full CRUD/async
examples, testing setup). This file captures only the design intent and
invariants that are *not* obvious from the source itself.

## What longjrm is

A lightweight JSON Relational Mapping (JRM) library: JSON in, SQL out, no
data models inside applications. The point is to be the **opposite** of an
ORM — code talks to database models directly via dicts and lists.

When choosing between alternative implementations, prefer the one that
keeps the user's data shape as plain JSON-compatible Python (`dict`,
`list`, scalars, `datetime`). Don't introduce row classes, schemas, or
mapping layers.

## Supported databases & extension point

Postgres, MySQL/MariaDB, Oracle, DB2, SQL Server, SQLite, Spark, plus any
DB-API 2.0 driver via `GenericConnector`. The authoritative driver
registry is [longjrm/connection/driver_map.json](longjrm/connection/driver_map.json) —
add a new entry there, then implement a `Db` subclass (see "ABC trap"
below) and register it in [longjrm/database/__init__.py](longjrm/database/__init__.py).
Its column types go in [longjrm/utils/sql_types.py](longjrm/utils/sql_types.py),
which imports no driver on purpose: a type lookup must work where the
engine's driver is not installed.

## Error contract (invariant)

LongJRM is a generic DB library, so it follows DB-API/EAFP: data methods
**return a result dict on success (`status: 0`) and raise on failure.** Do
not add methods that swallow operational errors into a `{"status": -1}`
return — a sentinel an unchecked caller reads as success is the bug
exceptions prevent, and it silently breaks transactions:
`pool.transaction()` rolls back only when an exception propagates out of the
block, so a method that catches-and-returns inside a transaction causes the
context manager to **commit** the partial work.

- New CRUD / SQL / script methods: on an **operational** failure let the
  driver exception propagate (or `log + raise`, as `merge` does). Return the
  result dict only on success. Don't add a `try/except` that only logs and
  re-raises — keep `try` solely for a `finally` (cursor cleanup) or an
  `except` that does real work (e.g. `execute_script` rolls back first).
- **Misuse / bad arguments** (invalid columns, empty/missing `key_columns`,
  malformed `data`/`conditions`) raise `ValueError`/`TypeError` *before* any
  DB work — see `select`, `merge`, `bulk_update`. Don't return `{"status":
  -1}` for these.
- **Streaming is the deliberate exception** (`stream_*`, `stream_to_csv`):
  per-row / aggregate `status` + `max_error_count` / `abort_on_error` give
  partial-failure tolerance. Hard failures still raise.
- "Don't crash the batch" belongs in the *application* layer (wrap and
  convert to the app's own status/alert), not in the library.

The whole data API now obeys this (the historical `insert`/`bulk_update`/
`merge_select`/`execute_script`/`run_script_from_file` swallowers were
converted to raise). Streaming is the only `status: -1` path left. Full
rationale: docs/database.md → "The Error Contract".

## Pool contract (invariant)

The pool's responsibility ends at checkout: it hands out a connection that
is alive and has autocommit **on**. After that the connection is the
caller's.

- **Autocommit.** Every checkout sets it on, through the connector's setter
  ([longjrm/connection/pool.py](longjrm/connection/pool.py)); what the caller
  does with it afterwards is the caller's responsibility, and whatever was
  left uncommitted is rolled back on return. The pool never *reads*
  autocommit. Library helpers that turn it off for their own work (batched
  `stream_*`, `execute_script(transaction=True)`) put back what they found,
  which is why a connector that sets autocommit its own way must also read
  it its own way.
- **No failover after checkout.** A connection is never replaced and a
  statement is never re-run. The DBUtils backend is given a failure class no
  driver raises (`_NoFailover`) for exactly this, set after the caller's
  `dbutils_opts` so that it cannot be overridden. Do not pass driver
  exception classes as `failures`, and do not add `begin()`-style
  declarations to live with failover: with it on, an ordinary SQL error
  inside a transaction drops the uncommitted rows and commits the re-run
  statement alone, with a success status (0.3.0 did this). A dead connection
  is replaced *at checkout*, by the liveness ping.

`longjrm/tests/pool_contract_test.py` holds both halves against live
databases on both backends; `test_pool_no_failover.py` holds the second
without a server. Full rationale: README → "After checkout: no reconnect,
no re-run".

## SQL expressions in values (invariant)

`Raw` ([longjrm/utils/sql.py](longjrm/utils/sql.py), exported from the
package root) is the only type-safe way to pass a SQL expression as a
value: constructors and WHERE parsers recognize it by `isinstance` and
render it at SQL-construction time, so JSON-deserialized data can never
produce one. A `str` value is always data: it is bound, or quoted in inline
mode, whatever it contains.

**Never add string-content-based SQL detection.** Any scheme that promotes a
string to SQL based on its content (keyword lists, prefix/wrapper
conventions, substring checks) can be triggered by values arriving in
untrusted JSON — that's an injection vector by construction. Versions up to
0.5.0 had one: a string containing a backtick-quoted CURRENT keyword
(`` `CURRENT TIMESTAMP` ``) was written into the statement whole, so any
client string could carry SQL. It was removed, not narrowed;
`StringsAreAlwaysDataTests` in `longjrm/tests/raw_expr_test.py` holds the
rule. When a new expression need comes up, the answer is `Raw(...)`, not a
new magic string.

## Column names from data keys (invariant)

The keys of `data` in `insert` / `update` / `merge` / `bulk_update` are the
column names of the statement. A name cannot be bound, so it is written into
the SQL text. Every place that turns keys into SQL passes them through
`sql_utils.check_column_names` first, which refuses anything that is not a
plain name, a quoted name, or names joined by dots, so a key arriving in
untrusted JSON cannot carry SQL. Up to 0.6.0 keys were written as given.

**A new statement builder or dialect override that reads `data.keys()` must
call the check**; the merge overrides also pass `key_columns` and
`update_columns`. For a list of records the statement comes from the first
record, so check that one and not every row: checking each record slowed a
20,000-row merge on SQLite by 40%. `longjrm/tests/test_column_names.py` holds
the rule on every engine without a database.

## Async API design (Strategy A: threadpool-backed)

This is the load-bearing design decision in 0.2.0 and the one most likely
to be misunderstood.

- `AsyncDb` ([longjrm/database/async_db.py](longjrm/database/async_db.py)) wraps the synchronous `Db`
  returned by `get_db()`. Each public method dispatches through
  `asyncio.to_thread`, so the event loop is free while the (still-sync)
  DB-API driver does its I/O.
- `Pool.aclient()` / `Pool.atransaction()` ([longjrm/connection/pool.py](longjrm/connection/pool.py))
  **deliberately reuse** the synchronous `client()` / `transaction()`
  context managers via `asyncio.to_thread(cm.__enter__ / __exit__)`.
  Session setup/teardown, autocommit toggling, and isolation levels have
  a single source of truth in the sync path; the async path inherits any
  change there automatically. Do not reimplement these on the async side.
- Each `AsyncDb` instance holds an `asyncio.Lock` to serialize concurrent
  calls on a shared connection. `gather()` on one `AsyncDb` is safe
  (serialized), not corrupt; for real concurrency, check out one client
  per branch (`async with pool.aclient()` inside each task).

### Async invariants — do not break these

1. **Never call sync `Db` methods directly inside `async def` code in
   this repo.** Wrap with `await asyncio.to_thread(...)` or move the call
   into the sync path. Direct calls block the event loop.
2. **Mirror sync method signatures 1:1 in `AsyncDb`.** When a new method
   is added to `Db` and is appropriate for async, add a matching
   `async def` that delegates via `asyncio.to_thread`, keeping parameter
   names, defaults, and return shape identical. This is what lets users
   mechanically migrate sync → async by adding `await`.
3. **Don't duplicate session / transaction logic.** If async needs to
   diverge, surface it on the sync side first.

### Scope (Phase 1 vs Phase 2)

- **Phase 1 (shipped)**: `select`, `query`, `execute`, `insert`, `update`,
  `delete`, `merge`, `commit` / `rollback` / `set_autocommit` /
  `get_autocommit`.
- **Phase 2 (shipped 0.2.0)**: `bulk_update`, `merge_select`, the
  `stream_*` family (with `AsyncIterator` adapters), `run_*_from_file`,
  `execute_script`.

### Async — out of scope

- **Spark**: owns its own scheduling; async tests skip it explicitly.
- **SQLite + SQLAlchemy `SingletonThreadPool`**: incompatible with
  threadpool dispatch (connections are thread-bound, `to_thread` hops
  threads). Use the DBUtils backend for SQLite under async. (SQLite +
  DBUtils works because `SqliteConnector.connect()` defaults to
  `check_same_thread=False`; the pool guarantees exclusive ownership.)

## ABC trap when adding a database

`Db` is an `abc.ABC`. A new subclass **must** implement:

- `get_cursor()`
- `get_stream_cursor()`
- `_build_upsert_clause(key_columns, update_columns, for_values=True)`

Missing any of these gives a `TypeError` at instantiation, not at
import — easy to miss in a quick smoke test. SQL dialect tweaks live in
narrow hooks, not in overrides of whole statements: `_paging_clauses()` for
how a select limits rows and `_lock_clauses()` for how it locks them (the
statement itself is assembled once in `_construct_select_sql()`),
`_locking_stream_cursor()` for the cursor a locking stream reads through,
`_construct_insert_sql()` /
`_construct_update_sql()` for returning written rows, and class attributes
such as `_limit_all` or the `_merge_select_*` family for single-value
differences.

## Test layout pointer

- Sync tests: `longjrm/tests/*_test.py` — run via `python -m unittest discover longjrm/tests *_test.py`.
- Async smoke: `longjrm/tests/async_select_test.py` — gated on TCP
  reachability (1s probe) so an environment without DB2/Oracle/SQL
  Server doesn't pay the driver timeout cost.
- Filter to a single DB with `TEST_DB=postgres` or `--db=postgres`.

## Things that are *not* in this file on purpose

- CRUD / where-condition / placeholder syntax → README + `db.py`.
- Module tree → `ls`.
- Dependency list → [pyproject.toml](pyproject.toml) (`dependencies` + `optional-dependencies`).
- Step-by-step "add a database" tutorial → contribute to README if needed.
