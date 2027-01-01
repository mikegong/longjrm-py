# longjrm-py

**longjrm-py** is a JSON Relational Mapping (JRM) library for Python 3.10+ that provides a hybrid adapter for connecting object-oriented programming with various database types. The library bridges the gap between OOP and databases that don't naturally support object-oriented paradigms, offering a more adaptable alternative to traditional ORMs.

## Quickstart

```python
import os
from longjrm.database import get_db
from longjrm.connection.pool import Pool, PoolBackend
from longjrm.config.config import DatabaseConfig

# 1. Configure and create pool (load password from environment variable)
config = DatabaseConfig(
    type="postgres",
    host="localhost",
    user="app",
    password=os.environ["DB_PASSWORD"],
    database="mydb"
)
pool = Pool.from_config(config, PoolBackend.DBUTILS)

# 2. Use database with context manager
with pool.client() as client:
    db = get_db(client)
    
    # Insert
    db.insert("users", {"name": "Alice", "email": "alice@example.com"})
    
    # Select
    result = db.select("users", ["id", "name"], {"name": "Alice"})
    print(result["data"])  # [{"id": 1, "name": "Alice"}]

# 3. Cleanup
pool.dispose()
```

## Overview

**JRM (JSON Relational Mapping)** is designed to build a direct adapter between applications and databases via JSON data instead of OOP objects. The core philosophy:

- **Eliminate application data models** - Work directly with database models as the only data source
- **JSON in, JSON out** - Input and output of database operations are JSON data instead of OOP objects
- **Leverage the database engine** - Generate required data structures through the database engine, which is optimized for data computation and outperforms most customized applications
- **Reduce development cost** - This programming paradigm can reduce development cost tremendously

This innovative approach circumvents the limitations often encountered with traditional Object-Relational Mapping (ORM) in non-object-oriented databases.

## Key Features

- **Multi-Database Support**: Unified interface for MySQL, PostgreSQL, and more databases that support DB-API 2.0
- **JSON-Based Operations**: Direct JSON input/output for database operations
- **Connection Pooling**: Efficient connection management with DBUtils, SQLAlchemy, and Spark pooling backends
- **Sync + Async API**: Use `get_db()` / `pool.client()` from sync code, `get_async_db()` / `pool.aclient()` from `async def` (FastAPI / aiohttp / Sanic). Both can coexist in the same process — see [Async Usage](#async-usage-fastapi--aiohttp--sanic).
- **Configuration Management**: Flexible configuration via JSON files or environment variables
- **Lightweight Design**: Minimal overhead compared to traditional ORMs
- **Database Agnostic**: Consistent API across different database types
- **Automatic Connection Management**: Context manager pattern for safe resource handling
- **Session Context Support**: Pass variables like `user_id` to connection sessions for RLS or auditing

## Advanced Features

- **Placeholder Support**: Supports both positional (`%s`, `?`) and named placeholders (`:name`, `%(name)s`, `$name`) with automatic detection and conversion
- **SQL Expressions**: Type-safe `Raw` sentinel for server-side expressions — `from longjrm import Raw, CURRENT_TIMESTAMP` — rendered into SQL at construction time; untrusted JSON can never produce one

## Architecture

`longjrm` has been refactored to use a **Connector Factory** pattern, replacing the legacy `DatabaseConnection` class. This allows for:

1.  **Strict Configuration**: `DatabaseConfig` explicitly defines connection parameters.
2.  **Dynamic Connector Selection**: The factory selects the appropriate `BaseConnector` subclass (e.g., `PostgresConnector`, `OracleConnector`) or falls back to a **Generic Connector** for any DB-API 2.0 compliant driver.
3.  **Connection Pooling**: Seamless integration with `SQLAlchemy` and `DBUtils` pooling backends via the `Pool` class.

## Supported Databases

`longjrm` supports a wide range of databases "out of the box":

-   **PostgreSQL** (`psycopg` v3)
-   **MySQL / MariaDB** (`pymysql`)
-   **Oracle** (`oracledb`)
-   **IBM Db2** (`ibm_db_dbi`)
-   **SQL Server** (`pyodbc`)
-   **SQLite** (`sqlite3`)
-   **Apache Spark** (`pyspark` SQL) — Uses singleton `SparkSession` which natively manages concurrency; exposed as a pooling backend for unified API
-   **Generic DB-API**: Any other database with a standard Python DB-API 2.0 driver.

## Features

### Core Operations
-   **CRUD**: Simple `insert`, `select`, `update`, `delete`, `merge` (upsert) methods.
-   **Querying**: `query()` for standard fetches, with automatic dictionary row conversion.
-   **Tables**: `truncate()` in each engine's own spelling; `table_columns()` to see a table's columns as the database has them.
-   **Transactions**: `commit`, `rollback`, and context managers (`with pool.transaction() as tx:`).

### Advanced Operations

#### Streaming
Memory-efficient operations for large datasets using Python generators:
-   **`stream_query()`**: Yields rows one-by-one to avoid loading everything into RAM.
-   **`stream_query_batch()`**: Yields data in configurable batches (buckets).
-   **Tx Stream Operations**: `stream_insert()`, `stream_update()`, `stream_merge()` handle massive data movement with periodic auto-commits (e.g., every 10k rows).
-   **CSV Export**: `stream_to_csv()` streams query results directly to a file.

#### Bulk Loading
High-performance bulk operations:
-   **Bulk Load**: High-performance data loading using native methods (`COPY` for Postgres, `LOAD` for DB2).
-   **Data Export**: universal `stream_to_csv` for efficient file export and DB2-specific `EXPORT` support.
-   **Partition Management**: DB2-specific tools for partition attach/detach/add.
-   **Streaming**: Memory-efficient row-by-row processing for massive datasets.

#### Partition Management (DB2)
Specialized support for DB2 partition maintenance:
-   `add_partition()`, `attach_partition()`, `detach_partition()`, `drop_detached_partition()`.

## Installation

### Basic Installation

```bash
# Install core package with DBUtils pooling
pip install longjrm

# Or install from source
pip install -e .
```

### Installation with Optional Dependencies

```bash
# Install with SQLAlchemy support for advanced connection pooling
pip install longjrm[sqlalchemy]

# Install with all optional dependencies
pip install longjrm[all]

# Development installation with optional dependencies
pip install -e .[sqlalchemy]
```

### Development Setup

```bash
# Clone the repository
git clone https://github.com/mikegong/longjrm-py.git
cd longjrm-py

# Install in development mode with all dependencies
pip install -e .[all]

# Or install dependencies manually
pip install -r requirements.txt
pip install -e .

# Build package
python setup.py sdist bdist_wheel
```

### Dependency Overview

- **Core dependencies**: DBUtils, cryptography (always installed)
- **Optional dependencies**: 
  - `mysql`: PyMySQL ~= 1.1.0 for MySQL support
  - `postgres`: psycopg[binary] >= 3.1.0 for PostgreSQL support
  - `sqlalchemy`: SQLAlchemy ~= 2.0.0 for advanced connection pooling features

## Configuration

### Runtime Configuration (12-Factor App Compliant)

The library follows **12-Factor App** principles for configuration management, particularly **Factor III: Config**. Configuration can be provided through:

1. **Environment Variables** (recommended for production)
2. **Configuration Files** (suitable for development or multiple databases environment)
3. **Programmatic Configuration** (for testing and embedded applications)

#### Environment-Based Configuration

For production deployments following 12-Factor principles, configure via environment variables:

```bash
# Single database configuration
export JRM_DB_TYPE=mysql
export JRM_DB_HOST=localhost
export JRM_DB_USER=username
export JRM_DB_PASSWORD=password
export JRM_DB_PORT=3306
export JRM_DB_NAME=production_db
export JRM_DB_KEY=mysql-prod

# Or use a complete JSON configuration
export JRM_DATABASES_JSON='{"mysql-prod": {"type": "mysql", "host": "db.example.com", "user": "app", "password": "secret", "port": 3306, "database": "prod"}}'

# Control configuration source precedence
export JRM_SOURCE=env  # Force environment-only (ignore files)
export JRM_SOURCE=files  # Force file-only (ignore environment)
export JRM_SOURCE=auto  # Default: smart precedence (env > files > defaults)
```

#### Configuration Precedence (JRM_SOURCE=auto)

1. **Environment paths**: If `JRM_CONFIG_PATH` or `JRM_DBINFOS_PATH` is set → load from files
2. **Environment variables**: If any `JRM_*` database variables exist → load from environment
3. **Default files**: If `./config/{jrm.config.json, dbinfos.json}` exists → load those
4. **Fallback**: Attempt environment loading (raises error if nothing configured)

### Database Configuration Files

Create database configuration files in JSON format:

```json
{
    "mysql-test": {
        "type": "mysql",
        "host": "localhost",
        "user": "username",
        "password": "password",
        "port": 3306,
        "database": "test"
    },
    "postgres-test": {
        "type": "postgres",
        "host": "localhost",
        "user": "username",
        "password": "password",
        "port": 5432,
        "database": "test"
    }
}
```

#### `jrm.config.json` vs `dbinfos.json`

File-based configuration uses **two files with distinct roles** (both optional — you can use either or both):

| File | Role | Shape |
|------|------|-------|
| `jrm.config.json` | Application settings: `default_db` and pool tuning (`jrm_max_conn_pool_size`, `jrm_connect_timeout`, etc.), plus an optional nested `databases` block | Wrapper object; databases live under a `"databases"` key |
| `dbinfos.json` | A catalog of database connections — nothing else | Flat `{ "db-name": { ...connection... } }` map (the example above) |

How they combine in `JrmConfig.from_files(config_path, dbinfos_path)`:

- **Database definitions are merged**: entries from `dbinfos.json` are applied first, then `jrm.config.json`'s `databases` block — so on a key conflict, **`jrm.config.json` wins**.
- **`default_db` and pool tuning come only from `jrm.config.json`.** `dbinfos.json` contributes database entries only.

`jrm.config.json` can be used on its own (put your databases under its `databases` key). `dbinfos.json` can supply databases on its own too, but then `default_db` and pool settings fall back to defaults. At least one database must be defined across the files, or loading raises a configuration error.

See [docs/config.md](docs/config.md) for the full configuration reference.

## Usage

### Runtime Configuration Usage

#### Automatic Configuration (Recommended)

```python
from longjrm.config.runtime import get_config, require_db, using_db
from longjrm.connection.pool import Pool, PoolBackend
from longjrm.database.db import Db

# Automatically loads config based on environment or files
cfg = get_config()
db_config = require_db("mysql-prod")  # or require_db() for default

# Create connection pool
pool = Pool.from_config(db_config, PoolBackend.DBUTILS)

# Use with context manager for automatic DB selection
with using_db("mysql-prod"):
    with pool.client() as client:
        db = Db(client)
        result = db.select("users", ["*"])
```

#### Manual Configuration

```python
from longjrm.config.config import JrmConfig
from longjrm.config.runtime import configure, using_config
from longjrm.connection.pool import Pool, PoolBackend
from longjrm.database.db import Db

# Load configuration from specific files
cfg = JrmConfig.from_files("config/jrm.config.json", "config/dbinfos.json")

# Set as current configuration
with using_config(cfg):
    db_config = require_db("mysql-test")
    pool = Pool.from_config(db_config, PoolBackend.DBUTILS)
    # ... database operations

# Or configure globally for the current context
configure(cfg)

# Create connection pool
pool = Pool.from_config(cfg.require("mysql-test"), PoolBackend.DBUTILS)

# Use database with automatic connection management (recommended for single operations)
with pool.client() as client:
    db = Db(client)
    
    # Insert operation with JSON data
    data = {"name": "John Doe", "email": "john@example.com"}
    result = db.insert("users", data)

    # Select operation
    conditions = {"email": "john@example.com"}
    users = db.select("users", ["*"], where=conditions)

    # Update operation
    updates = {"name": "Jane Doe"}
    db.update("users", updates, conditions)

    # Delete operation
    db.delete("users", conditions)
```

## Usage Examples

### Basic Connection & Query

```python
from longjrm import Pool, get_config

# 1. Initialize Pool (loads config automatically from env/files)
#    or explicitly: Pool.from_config(DatabaseConfig(type='postgres', ...))
cfg = get_config()
pool = Pool.from_config(cfg.require('mydb'), pool_backend='dbutils')

# 2. Use client context
with pool.client() as client:
    db = get_db(client)
    
    # Select
    result = db.select("users", ["id", "name"], {"active": True})
    print(result['data'])
    
    # Insert
    db.insert("users", {"name": "Alice", "active": True})
```

### WHERE Conditions

`where` accepts JSON-style conditions. Multiple keys are AND-ed together:

```python
# Simple equality (AND-ed)
db.select("users", where={"status": "active", "department": "Engineering"})

# Operators (per-column)
db.select("users", where={"age": {">=": 18, "<": 65}, "status": {"!=": "banned"}})

# IN / NOT IN — several equivalent forms
db.select("users", where={"role": {"IN": ["admin", "editor"]}})
db.select("users", where={"id":   {"NOT IN": [1, 2, 3]}})
db.select("users", where={"$in":  {"role": ["admin", "editor"]}})
db.select("users", where={"$nin": {"id": [1, 2, 3]}})
#   Empty lists are safe: IN [] is always false, NOT IN [] is always true.

# NULL handling — None becomes proper IS [NOT] NULL, never `= NULL`
db.select("users", where={"deleted_at": None})          # deleted_at IS NULL
db.select("users", where={"deleted_at": {"!=": None}})  # deleted_at IS NOT NULL
db.select("users", where={"role": {"IN": ["admin", None]}})  # role IN (?) OR role IS NULL

# Logical operators
db.select("users", where={"$or": [{"status": "active"}, {"role": "admin"}]})

# ... may be nested. Two OR groups go inside an $and:
db.select("users", where={"$and": [
    {"$or": [{"status": "active"}, {"role": "admin"}]},
    {"$or": [{"city": "Toronto"}, {"city": "Boston"}]},
]})
# (A AND B) OR C. Keys of one dict in an $or list are alternatives too, so the
# AND has to be written as $and:
db.select("users", where={"$or": [
    {"$and": [{"status": "active"}, {"age": {">=": 18}}]},
    {"role": "admin"},
]})

# SQL expressions as values (rendered into SQL, never bound) — see below
from longjrm import Raw, CURRENT_DATE
db.select("events", where={"created_at": {">=": Raw("CURRENT_DATE - 7")}})
```

Values are parameter-bound by default. Only `=`/`==` and `!=`/`<>` are defined
against `None`; any other operator with `None` raises `ValueError`. See
[docs/database.md](docs/database.md#where-conditions) for the full condition
reference (comprehensive form, inline/`dynamic_param`, all operators).

### Row Locks

`lock` in a select's options locks the rows it reads until the transaction ends;
`lock_wait` says what to do about a row someone else holds:

```python
with pool.transaction() as tx:
    db = get_db(tx.client)
    job = db.select("jobs", ["id"], {"taken_at": None},
                    {"order_by": ["id"], "limit": 1, "lock": "update", "lock_wait": "skip_locked"})
```

`stream_select` takes the same two options and streams the locked rows inside
the transaction. Engines differ in which locks they have: see
[docs/database.md → Row Locks](docs/database.md#row-locks).

### Streaming Export

```python
# Stream query results to CSV with low memory usage
db.stream_to_csv(
    sql="SELECT * FROM large_audit_logs", 
    csv_file="audit_export.csv",
    options={"header": "Y", "batch_size": 5000}
)
```

### Column Types Across Databases

`longjrm.utils.sql_types` maps a column type between engines in two steps: the
type as one engine names it (what its catalog reports) becomes a canonical token,
and the token renders as the type another engine writes in DDL. No driver is
imported, so it works where an engine's driver is not installed.

```python
from longjrm.utils.sql_types import canonical_type, render_type, fallback_type

token = canonical_type("db2", "DECIMAL")                # 'DECIMAL'
render_type(token, "postgres", 12, 2)                   # 'NUMERIC(12,2)'
render_type(canonical_type("oracle", "DATE"), "mysql")  # 'DATETIME(6)'
fallback_type("postgres")                               # 'TEXT', for a type with no token
```

Postgres, MySQL/MariaDB, DB2, Oracle, SQL Server, SQLite and Spark are described
on both sides. A rendering never narrows silently: a size past what the engine's type
holds takes its widest type of the same kind (DB2 `DECIMAL` past 31 digits is
`DECFLOAT(34)`), and a negative length is no limit, as SQL Server reports `MAX`.
`canonical_type` returns `None` for a type it does not know; create that column as
`fallback_type`.

A timestamp with a time zone is its own token, `TIMESTAMPTZ`. MySQL, DB2 and SQLite have
no type that keeps a zone: they write it as their plain timestamp, longjrm writes an aware
datetime to them converted to UTC, and such a column is read as UTC
(`stores_zones_as_utc`).

## Connection Pooling Backends

`Pool.from_config(cfg, PoolBackend.DBUTILS)` and `PoolBackend.SQLALCHEMY`
give you the same API over two different poolers. They are not equivalent in
one respect worth knowing before you choose.

### Stale connections

A pooled connection can die while it sits idle — a firewall or NAT device
drops the idle TCP mapping, a load balancer times it out, the server restarts.
Nothing tells the client. The socket looks fine until the next statement, and
that statement is the one that fails.

A pool guards against this by checking a connection when it hands it back out.
Both backends do, but they get there differently:

| | how it checks | works out of the box |
|---|---|---|
| **SQLAlchemy** | `pool_pre_ping`, implemented by SQLAlchemy per dialect | every database |
| **DBUtils** | calls `ping()` **on the connection object** | only where the driver has one |

`ping()` is a MySQLdb interface. PyMySQL and `oracledb` have it; **psycopg,
pyodbc, sqlite3 and `ibm_db_dbi` do not**. When DBUtils calls a `ping()` that
isn't there it catches the `AttributeError`, reads it as *"this driver cannot
be pinged"*, sets its own flag to `0` and **never checks that connection
again** — silently, with no log line. Its own documentation is explicit about
the condition: *"checked with the `ping()` method **if such a method is
available**"*.

So on Postgres the DBUtils pool would hand out dead connections as healthy.
longjrm closes this by supplying the method DBUtils looks for
(`BaseConnector.attach_liveness`, called for every pooled connection as it is
created); the per-driver probe behind it is `ping_dbapi()`, which connectors
override:

- **Postgres** — an empty query (`PQexec("")`), one protocol round trip with no
  cursor and no risk of opening a transaction. ~10 ms on a WAN link.
- **DB2** — `SELECT 1 FROM SYSIBM.SYSDUMMY1`.
- **MySQL, Oracle** — untouched; the driver's own `ping()` is used.
- **SQLite** — no check. A connection to a local file does not go stale.
- **SQL Server** — **not covered.** `pyodbc.Connection` is a C type that
  accepts no new attributes, so there is nowhere to put the method. Creating a
  DBUtils pool for SQL Server logs a warning saying so. **Use the SQLAlchemy
  backend if your SQL Server connections can sit idle.**

Detection is not free when the connection died *silently* (a dropped NAT
mapping rather than a closed socket): the probe has to wait for the TCP
retransmit timeout, around 20 seconds, before it can conclude anything. That
is a property of TCP, not of the pool — but it is paid on the checkout that
follows a long idle period. Where that matters, pass libpq's
`tcp_user_timeout` through `options` to shorten it.

### After checkout: no reconnect, no re-run

Once a connection has been handed out, the pool never replaces it and never
re-runs a statement on it. A database error reaches you as that error, and the
transaction it happened in stays as the database left it. Both backends behave
this way.

For the DBUtils backend this changed in 0.4.0. DBUtils has a failover of its
own: on an error it takes for a broken connection, it opens a new connection
and runs the failed statement again. longjrm used to tell it that every
database error was a broken connection, with these results:

- Inside a transaction, an ordinary error such as a duplicate key could report
  success. The uncommitted rows were dropped with the old connection, and the
  re-run statement was committed alone on the new one. On MySQL the same case
  stalled on a lock wait, and on DB2 it hung.
- A session lost in the middle of a transaction ended the same way, with only
  the statements after the loss committed.
- Outside a transaction, a statement whose first attempt had already reached
  the server could be applied a second time.

That failover is now switched off, and it cannot be switched back on: a
`failures` entry in `dbutils_opts` is ignored. What you will notice: if a connection dies
**while you hold it**, the next statement raises the driver's error. It used to
be retried on a new connection behind your back. Return the connection and
check out again (a dead pooled connection is replaced at checkout, as described
above), then retry at a level that knows whether a retry is safe.

SQL Server on the DBUtils backend has no check at checkout (see above), so a
stale pooled connection there now fails on its first statement. Use the
SQLAlchemy backend for SQL Server.

### Adding a database

A new connector overrides `ping_dbapi()` if its driver has no `ping()` of its
own and `SELECT 1` is not valid SQL for it. One rule when you do: **the probe
must never raise `AttributeError`, `IndexError`, `TypeError` or `ValueError`.**
Those four are exactly what DBUtils reads as "no ping available", so leaking
one turns the check off permanently and silently. `attach_liveness` funnels
everything into the driver's `OperationalError` for this reason;
`longjrm/tests/liveness_test.py` guards it.

## Async Usage (FastAPI / aiohttp / Sanic)

Starting with **0.2.0**, longjrm exposes an async-friendly API alongside the
synchronous one. It is designed for callers that already live inside an event
loop (FastAPI, aiohttp, Sanic, Starlette) so they don't have to wrap every
call in `run_in_threadpool` themselves.

### How it works

This is **threadpool-backed async**: the underlying drivers (psycopg, pymysql,
oracledb, pyodbc, ibm_db, sqlite3) remain synchronous, and `AsyncDb`
dispatches each call through `asyncio.to_thread` so the event loop stays
unblocked. Behavior, return shape, and error semantics mirror the sync API
exactly — the only difference is that methods return awaitables.

> For C10K-class throughput, evaluate a native async driver (asyncpg,
> `psycopg.AsyncConnection`, aiomysql) directly. longjrm's async API
> trades raw throughput for ergonomic parity with the sync API and
> support for every database the sync API supports.

### Choosing sync vs async

| Use the sync API (`get_db` / `pool.client()`) | Use the async API (`get_async_db` / `pool.aclient()`) |
|---|---|
| CLI tools, scripts, cron jobs | FastAPI / aiohttp / Sanic / Starlette routes |
| ETL / batch / data engineering | aiogram bots, websocket handlers |
| Django views, Flask, sync workers | Anything running inside an `async def` |
| Spark workloads | Mixed apps: route in async, worker in sync |

Both can coexist in a single process without conflict — the choice is at the
call site, not a global flag.

### Async API quickstart

```python
import asyncio
from longjrm.config.config import DatabaseConfig
from longjrm.connection.pool import Pool, PoolBackend
from longjrm.database import get_async_db

config = DatabaseConfig(type="postgres", host="localhost",
                        user="app", password="...", database="mydb")
pool = Pool.from_config(config, PoolBackend.DBUTILS)

async def main():
    async with pool.aclient() as client:
        db = get_async_db(client)
        await db.insert("users", {"name": "Alice", "email": "a@x.io"})
        result = await db.select("users", ["id", "name"], {"name": "Alice"})
        print(result["data"])

asyncio.run(main())
pool.dispose()
```

### Async transactions

```python
async with pool.atransaction() as tx:
    db = get_async_db(tx.client)
    await db.insert("orders", {"user_id": 1, "total": 99.99})
    await db.update("inventory", {"stock": "`stock - 1`"}, {"sku": "A1"})
    # Auto-commit on success, auto-rollback on exception
```

### FastAPI integration

```python
from fastapi import FastAPI, Depends
from longjrm.connection.pool import Pool, PoolBackend
from longjrm.database import get_async_db

pool = Pool.from_config(...)
app = FastAPI()

@app.on_event("shutdown")
def _close(): pool.dispose()

@app.get("/users/{user_id}")
async def get_user(user_id: int):
    async with pool.aclient() as client:
        db = get_async_db(client)
        result = await db.select("users", ["*"], {"id": user_id})
        return result["data"][0] if result["count"] else {"error": "not found"}
```

### Streaming reads (async iterator)

`stream_query()` / `stream_query_batch()` return an async iterator that
fetches rows one at a time without buffering the whole result set:

```python
async with pool.aclient() as client:
    db = get_async_db(client)

    # Row-by-row
    async for row_num, row, status in db.stream_query(
        "SELECT * FROM big_table"
    ):
        if status == 0:
            await process(row)

    # Or in batches (e.g. 500 rows per chunk)
    async for total, batch, status in db.stream_query_batch(
        "SELECT * FROM big_table", batch_size=500,
    ):
        await process_batch(batch)
```

The iterator holds the AsyncDb's internal lock for the lifetime of
iteration (the underlying DB-API cursor cannot be shared). The lock is
released when the iterator ends or is closed: on exhaustion; after a
`break` or an exception leaves the `async for`, where Python finalizes
the dropped generator and the next `await` on that `AsyncDb` sees the
release; or immediately, with `contextlib.aclosing(...)`.

### Streaming writes

`stream_insert()` / `stream_update()` / `stream_merge()` accept a
**synchronous** iterable / generator and consume it in a worker thread
with periodic commits:

```python
def rows_from_csv():
    with open("data.csv") as f:
        for line in f:
            yield {"name": line.strip()}

async with pool.aclient() as client:
    db = get_async_db(client)
    await db.stream_insert(rows_from_csv(), "users", commit_count=10000)
```

Async iterables are not directly supported as the `stream` argument; if
your data source is async, materialize it first or use
`asyncio.to_thread` yourself.

### Concurrency rules

A single `AsyncDb` instance wraps a single DB-API connection, and DB-API
connections are not safe to use from multiple threads/coroutines
concurrently. `AsyncDb` enforces this with an internal `asyncio.Lock`:

```python
async with pool.aclient() as client:
    db = get_async_db(client)
    # OK — serialized by the internal lock (slower, but safe)
    a, b = await asyncio.gather(db.query(sql1), db.query(sql2))
```

For real concurrency, check out one client per branch:

```python
async def fetch(sql):
    async with pool.aclient() as client:
        return await get_async_db(client).query(sql)

a, b = await asyncio.gather(fetch(sql1), fetch(sql2))   # truly parallel
```

### Using the sync API inside an async framework (alternative pattern)

If you only have a couple of DB calls inside an `async def` route and don't
want the async API, you can still use the sync API correctly — the rule is:
**never call sync DB methods directly inside `async def`**. Two safe
patterns:

**1. Pure sync endpoint (preferred when you don't `await` anything else)**

FastAPI auto-dispatches sync `def` endpoints to a worker thread pool, so
calling sync longjrm directly is safe — the event loop is never on the
hook.

```python
from fastapi import FastAPI
from longjrm.database import get_db

app = FastAPI()

@app.get("/users/{user_id}")
def get_user(user_id: int):                # note: def, not async def
    with pool.client() as client:
        db = get_db(client)
        result = db.select("users", ["*"], {"id": user_id})
    return result["data"]
```

**2. Wrap sync calls with `run_in_threadpool` (when the route must be async)**

If the route is `async def` for other reasons (e.g. it `await`s an HTTP
client or Redis), use Starlette's `run_in_threadpool` to keep the loop free:

```python
from starlette.concurrency import run_in_threadpool
from longjrm.database import get_db

@app.get("/users/{user_id}")
async def get_user(user_id: int):
    payload = await some_external_api(user_id)            # real await

    def _db_work():
        with pool.client() as client:
            db = get_db(client)
            return db.select("users", ["*"], {"id": user_id})

    result = await run_in_threadpool(_db_work)
    return {"user": result["data"][0], "extra": payload}
```

> **Anti-pattern — never do this.** Calling sync longjrm methods directly
> inside an `async def` blocks the event loop for the entire duration of
> the SQL, which freezes every other in-flight request, websocket, and
> background task in the same worker:
>
> ```python
> @app.get("/bad")
> async def bad():
>     with pool.client() as client:        # ❌ blocks the event loop
>         db = get_db(client)
>         return db.select("users", ["*"])
> ```

### Worker thread tuning

`asyncio.to_thread` uses the default `ThreadPoolExecutor`, whose default
worker count is `min(32, os.cpu_count() + 4)`. For DB-bound async workloads,
you may want to raise this in `main()` before spawning tasks:

```python
import asyncio
from concurrent.futures import ThreadPoolExecutor

async def main():
    loop = asyncio.get_running_loop()
    loop.set_default_executor(ThreadPoolExecutor(max_workers=64))
    # ... rest of your async app
```

FastAPI/Starlette use anyio's separate threadpool for sync `def` endpoints
— the asyncio default executor used by `to_thread` is independent and does
not contend with it.

### Known limitations

- **SQLite + SQLAlchemy `SingletonThreadPool`** is not compatible with
  threadpool dispatch (SQLite connections are thread-bound by default; the
  singleton pool keeps them on a single thread). For SQLite under async,
  use the **DBUtils** backend.
- **Spark** does not have an async API in this release; Spark itself owns
  scheduling and concurrency.

---

## Dependencies

-   **Core**: `DBUtils`, `cryptography`
-   **Drivers (Optional)**:
    -   `psycopg` (Postgres)
    -   `pymysql` (MySQL)
    -   `oracledb` (Oracle)
    -   `pyodbc` (SQL Server)
    -   `ibm_db` (DB2)
    -   `pyspark` (Spark)

### Database Client Architecture

Each database operation requires a "client" object containing:
- `conn`: Database connection object
- `database_type`: Type identifier (mysql, postgres, etc.)
- `database_name`: Logical database name
- `db_lib`: Python database driver such as psycopg, pymysql

## Testing

### Setup for Testing

First, install the package in development mode:

```bash
# Install longjrm in development mode
pip install -e .
```

### Configure Test Databases

Test scripts expect database configurations in `test_config/dbinfos.json`. Copy from `test_config/dbinfos_example.json` and update with actual credentials:

```json
{
    "postgres-test": {
        "type": "postgres",
        "host": "localhost",
        "user": "username",
        "password": "password",
        "port": 5432,
        "database": "test"
    },
    "mysql-test": {
        "type": "mysql",
        "host": "localhost",
        "user": "username", 
        "password": "password",
        "port": 3306,
        "database": "test"
    }
}
```

### Run Tests

```bash
# Recommended: Run as module from project root
python -m longjrm.tests.select_test
python -m longjrm.tests.connection_test

# Filter for specific database (e.g. Oracle, DB2, SQLServer)
# This uses dynamic discovery from test_config/dbinfos.json
python -m longjrm.tests.connection_test --db=oracle
python -m longjrm.tests.select_test --db=db2
python -m longjrm.tests.transaction_test --db=sqlserver

# Alternatively, if installed in editable mode (pip install -e .):
python longjrm/tests/select_test.py --db=postgres
```

### Test Coverage

The test suite provides comprehensive coverage of all database operations:

- **`connection_test.py`**: Basic database connectivity testing
- **`pool_test.py`**: Connection pooling and select operations testing  
- **`insert_test.py`**: Comprehensive insert functionality testing
  - Single record insertion
  - Bulk record insertion
  - Error handling and edge cases
  - CURRENT keyword support
  - `return_columns` where the engine supports it, and its refusal elsewhere
- **`select_test.py`**: SELECT query operations testing
  - Basic SELECT with WHERE conditions
  - Column selection and filtering
  - Complex query patterns
  - GROUP BY, LIMIT / OFFSET paging, non-integer LIMIT refused
- **`update_test.py`**: UPDATE operations testing
  - Single and batch record updates
  - Conditional updates with WHERE clauses
  - `return_columns` where the engine supports it, and its refusal elsewhere
  - Cross-database compatibility
- **`delete_test.py`**: DELETE operations testing
  - Conditional deletions
  - Bulk deletion operations
  - Safety checks and constraints
- **`merge_test.py`**: MERGE/UPSERT operations testing
  - Insert-or-update logic
  - Conflict resolution strategies
  - Database-specific merge implementations
- **`placeholder_test.py`**: SQL placeholder handling testing
  - Positional placeholder support (`%s`, `?`)
  - Named placeholder support (`:name`, `%(name)s`, `$name`)
  - Automatic placeholder detection and conversion
  - Cross-database placeholder compatibility
- **`pool_contract_test.py`**: What the pool guarantees, on both backends
  - Autocommit is on at every checkout, whatever the previous caller left
  - After checkout a connection is never replaced and a statement never re-run
  - Errors inside transactions, tolerant streams, sessions killed mid-use

## Project Layout

```
longjrm/
├── __init__.py                 # Package init with NullHandler logging
├── config/                     # Configuration management
│   ├── config.py               # JrmConfig loader (env + JSON files)
│   └── runtime.py              # Process-wide active config
├── connection/                 # Connection & pool management
│   ├── connectors.py           # Base + per-DB connector classes
│   ├── driver_map.json         # Authoritative driver registry
│   ├── driver_registry.py      # Driver loading / threadsafety fixes
│   ├── dsn_parts_helper.py     # DSN parsing
│   └── pool.py                 # Pool + sync/async context managers
├── database/                   # CRUD operations
│   ├── __init__.py             # get_db() / get_async_db() factories
│   ├── db.py                   # Base Db (ABC) with sync CRUD
│   ├── async_db.py             # AsyncDb wrapper (threadpool dispatch)
│   ├── postgres.py             # Postgres-specific overrides
│   ├── mysql.py                # MySQL/MariaDB-specific overrides
│   ├── sqlite.py               # SQLite-specific overrides
│   ├── oracle.py               # Oracle-specific overrides
│   ├── db2.py                  # DB2-specific overrides
│   ├── sqlserver.py            # SQL Server-specific overrides
│   ├── spark.py                # Spark SQL-specific overrides
│   ├── generic.py              # Generic DB-API 2.0 fallback
│   └── placeholder_handler.py  # Placeholder style conversion
├── tests/                      # Test suite (sync + async)
└── utils/                      # SQL / data / file helpers
```

## Design Patterns

### JRM Query Pattern
The `Db` class provides JSON-based CRUD operations with:
- JSON data format for column-value pairs
- Dynamic SQL generation with proper escaping
- SQL expressions as values via the `Raw` sentinel (`from longjrm import Raw, CURRENT_TIMESTAMP`); a plain string is always bound as data
- The keys of `data` are checked to be column names before a statement is built; anything else raises `ValueError`
- Placeholder handling varies by database library (`%s` for dbutils, `?` for others)

### ABC Interface Pattern
The `Db` class uses Python's Abstract Base Class (ABC) to enforce a formal interface contract:

```python
from abc import ABC, abstractmethod

class Db(ABC):
    @abstractmethod
    def get_cursor(self):
        """Required: Get execution cursor."""
        ...
    
    @abstractmethod
    def get_stream_cursor(self):
        """Required: Get streaming cursor."""
        ...
    
    @abstractmethod
    def _build_upsert_clause(self, key_columns, update_columns, for_values=True):
        """Required: Database-specific upsert syntax."""
        ...
```

**Benefits:**
- **Compile-time enforcement**: Missing implementations fail at class instantiation, not runtime
- **IDE support**: Better autocomplete and type hints for abstract methods
- **Clear contracts**: Explicit interface documentation for database adapter developers

### Factory Pattern
The `get_db()` factory function creates the appropriate database-specific instance:

```python
from longjrm.database import get_db

db = get_db(client)  # Returns PostgresDb, MySQLDb, etc. based on database_type
```

### Logging Strategy
The library follows Python logging best practices:
- Uses `logging.getLogger(__name__)` in modules
- Root package includes `NullHandler()` for library silence
- Applications control logging configuration and output

## Dependencies

### Core Dependencies
- DBUtils >= 3.0.3 (Connection pooling)
- cryptography >= 41.0.0 (Security)

### Database Drivers (installed based on your database needs)
- psycopg[binary] >= 3.1.0 (PostgreSQL support)
- PyMySQL >= 1.1.0 (MySQL support)
- oracledb >= 2.0.0 (Oracle support)
- pyodbc >= 4.0.39 (SQL Server support)
- ibm_db >= 3.2.0 (DB2 support)
- pyspark >= 3.3.0 (Spark support)

### Connection Pooling
- SQLAlchemy >= 2.0.0 (Advanced connection pooling backend)

## Release Process

PyPI publishing is wired up via [`.github/workflows/publish.yml`](.github/workflows/publish.yml)
and triggers **only** when a GitHub Release is *published*. Normal
`git push` and merges to `main` do **not** publish to PyPI.

### Steps to cut a release (example: `v0.2.0`)

1. **Bump version on a feature branch**:
   - Update `pyproject.toml` `version = "0.2.0"` — the only place the
     version is set
   - Move `CHANGELOG.md` `[Unreleased]` entries under a new
     `## [0.2.0] - YYYY-MM-DD` section
   - Commit and push the branch
2. **Merge to `main`** via PR.
3. **Tag the release commit on `main`**:
   ```bash
   git checkout main && git pull
   git tag -a v0.2.0 -m "Release v0.2.0"
   git push origin v0.2.0
   ```
4. **Create the GitHub Release** (this is the step that publishes to PyPI):
   - GitHub → *Releases* → *Draft a new release*
   - Choose tag `v0.2.0`
   - Paste the `CHANGELOG.md` section for `[0.2.0]` as the release notes
   - Click **Publish release**
5. **Verify**: the `Publish to PyPI` workflow run should appear under
   *Actions*. On success, the new version shows up at
   <https://pypi.org/project/longjrm/>.

### Pre-flight checklist

- [ ] `pyproject.toml` `version` matches the tag you are about to push
- [ ] `CHANGELOG.md` `[Unreleased]` is empty (or contains only items
      explicitly intended for the *next* release)
- [ ] All tests pass against at least one real database
- [ ] No documentation in `README.md` / `CLAUDE.md` still references the
      previous version number

### Notes

- The workflow uses [PyPI trusted publishing](https://docs.pypi.org/trusted-publishers/)
  (`id-token: write`), so there is no API token to rotate.
- The tag itself does not trigger publishing — only a *published*
  Release does. You can push a tag, inspect it, and only later create
  the Release.

## License

This project is licensed under the [Apache License 2.0](LICENSE).

Developed by Mike Gong at LONGINFO.

## Documentation

- [docs/database.md](docs/database.md) — full CRUD / select / streaming guide,
  and **[The Error Contract](docs/database.md#the-error-contract)** (when methods
  return a result dict vs. raise, the transaction interaction, and the streaming
  exception).
- [docs/transaction-management.md](docs/transaction-management.md) — transactions and isolation.
- [docs/config.md](docs/config.md) — configuration and pooling.
- [docs/spark.md](docs/spark.md) — Spark backend notes.

**Error handling in one line:** operations return a result dict on success
(`status: 0`) and **raise** on failure — wrap calls only where your application
must continue past an error. See the error contract above for the full rules.

All the documentation was compiled with assistance from Gemini 3 Pro, Claude Opus 4.5, and Claude Sonnet 4.
