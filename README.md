# pylibsql

[![PyPI](https://img.shields.io/pypi/v/pylibsql-community?label=PyPI)](https://pypi.org/project/pylibsql-community/)
[![python](https://img.shields.io/pypi/pyversions/pylibsql-community?label=python)](https://pypi.org/project/pylibsql-community/)
[![license](https://img.shields.io/github/license/bruno-gelb/pylibsql-community?color=orange)](https://github.com/bruno-gelb/pylibsql-community/blob/main/LICENSE)
[![build](https://img.shields.io/github/actions/workflow/status/bruno-gelb/pylibsql-community/ci.yml?branch=main&label=build)](https://github.com/bruno-gelb/pylibsql-community/actions/workflows/ci.yml?query=branch%3Amain)
[![tests](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Fbruno-gelb%2Fpylibsql-community%2Fbadges%2Ftests.json)](https://github.com/bruno-gelb/pylibsql-community/actions/workflows/ci.yml?query=branch%3Amain)
[![coverage](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Fbruno-gelb%2Fpylibsql-community%2Fbadges%2Fcoverage.json)](https://github.com/bruno-gelb/pylibsql-community/actions/workflows/ci.yml?query=branch%3Amain)

A pure-Python, `sqlite3`-compatible DB-API 2.0 driver for [libSQL](https://github.com/tursodatabase/libsql) servers
over the Hrana protocol (HTTP), with an async API and SQLAlchemy dialects, sync and async.

Swap the import and keep the code: `pylibsql.connect()` takes a libSQL server URL or a local file, the connection
behaves like `sqlite3`'s, and the exceptions are `sqlite3`'s own classes, so `except sqlite3.IntegrityError` keeps
working. Calls never hold up other threads, and every request has a timeout.

Not to be confused with [libsql/pylibsql](https://github.com/libsql/pylibsql), a 2023 C binding for local libSQL files
that was never released on PyPI: this package is a separate, pure-Python driver for libSQL servers.

## Install

On PyPI as `pylibsql-community`, imported as `pylibsql`. Python 3.12 or newer; the only dependency is
[httpx](https://www.python-httpx.org/).

```sh
pip install pylibsql-community
pip install 'pylibsql-community[sqlalchemy]'   # with the SQLAlchemy dialects
```

## Usage

A server URL connects to a libSQL server; anything else is a local database, opened by stdlib `sqlite3` with the
same arguments:

```python
import sqlite3

import pylibsql

server = pylibsql.connect("http://127.0.0.1:8080", autocommit=True)
local = pylibsql.connect("app.db", autocommit=True)  # a sqlite3.Connection

for db in (server, local):
    db.execute("CREATE TABLE IF NOT EXISTS users (id INTEGER PRIMARY KEY, name TEXT UNIQUE)")
    db.execute("INSERT INTO users (name) VALUES (?)", ("ada",))
    try:
        db.execute("INSERT INTO users (name) VALUES (:name)", {"name": "ada"})
    except sqlite3.IntegrityError as error:
        print(error)  # UNIQUE constraint failed: users.name
    db.row_factory = sqlite3.Row
    row = db.execute("SELECT id, name FROM users").fetchone()
    print(row["name"], dict(row))
    db.close()
```

To try it, start a libSQL server with Docker:

```sh
docker run --rm -p 127.0.0.1:8080:8080 ghcr.io/tursodatabase/libsql-server:latest
```

`pylibsql.AnyConnection` (`sqlite3.Connection | pylibsql.Connection`) types code that takes either.

### Server URLs

- `libsql://host`, `https://host`, `wss://host`: over HTTPS. `libsql://host?tls=0` for a server without TLS.
- `http://host:port`, `ws://host:port`: over plain HTTP, for a local server.
- The token goes in `auth_token=` (or `?authToken=` in the URL); it is sent as `Authorization: Bearer …`.
- `?mode=ro` opens it read-only (see below).

```python
import os

db = pylibsql.connect("libsql://db.example.com", auth_token=os.environ["DB_TOKEN"])
```

Credentials in the URL (`user:password@`) and other query parameters are refused rather than ignored.

### Transactions

The three modes of `sqlite3` (Python 3.12+) work the same:

- `autocommit=True`: SQL runs as written; `BEGIN`, `COMMIT` and `ROLLBACK` are yours to send.
- `autocommit=False`: a transaction is always open; `commit()` and `rollback()` end it and begin the next.
- The default, `LEGACY_TRANSACTION_CONTROL`: `BEGIN` is sent before INSERT, UPDATE, DELETE and REPLACE, and
  `commit()` ends the transaction; `isolation_level` picks `DEFERRED`, `IMMEDIATE` or `EXCLUSIVE`, `None` turns it
  off.

`with connection:` commits or rolls back as in `sqlite3`. A transaction stays open across calls: a `BEGIN IMMEDIATE`
in one `execute()` holds the write lock for the next ones. On a server, it holds it for at most 5 seconds (see
[below](#what-behaves-differently)).

## Async

`aconnect()` opens the same connection for asyncio. The calls that wait for the server are awaited, on
`httpx.AsyncClient`, with no threads behind them; the behavior, transactions and exceptions are the same, and the test
suite runs the same `sqlite3` tests on both.

```python
import asyncio
from contextlib import aclosing

import pylibsql


async def main():
    async with aclosing(await pylibsql.aconnect("http://127.0.0.1:8080")) as db:
        await db.execute("CREATE TABLE IF NOT EXISTS users (id INTEGER PRIMARY KEY, name TEXT)")
        async with db:  # commits, or rolls back on an exception
            await db.executemany("INSERT INTO users (name) VALUES (?)", [("ada",), ("grace",)])
        cursor = await db.execute("SELECT id, name FROM users")
        async for id, name in cursor:
            print(id, name)


asyncio.run(main())
```

- **`async with db:` ends the transaction, not the connection**, like `with db:` in `sqlite3`. `aclosing()` closes the
  connection, or `await db.close()`.
- **Methods instead of attributes**, where `sqlite3`'s attribute would take a round trip: `await
  db.set_autocommit(...)`, `await db.set_isolation_level(...)` and `await db.total_changes()`. `autocommit` and
  `isolation_level` can still be read.
- **Not coroutines**, since they send nothing: `db.cursor()` and `db.set_trace_callback()`. Fetching is a coroutine
  (`await cursor.fetchone()`).
- **Tasks can share a connection**: each call runs whole before the next one starts. They share its transaction too,
  so give a task that runs a transaction a connection of its own. Only the thread that opened a connection may use it.
- **A cancelled call** (`asyncio.timeout()`, a client that went away) rolls back the open transaction: the server drops
  it with the request, write lock included. The statement itself may have run, if it was outside a transaction. The
  connection stays usable.
- **Server URLs only**: a local path raises `NotSupportedError`, since stdlib `sqlite3` would block the event loop.
- **Connections share one pool of HTTP connections** per event loop, closed when `asyncio.run()` ends. Pass
  `http_client=` an `httpx.AsyncClient` of your own to use another. Only asyncio is supported, not Trio.

## Threads

`threadsafety` is 2: threads can share the module and connections, not cursors.

- **Waiting on the server never blocks other threads.** The I/O runs in httpx, which releases the GIL; a test checks
  that a thread keeps running while another waits on a locked database, and that two writers in one process both
  commit.
- **`check_same_thread`** works as in `sqlite3`: by default, using a connection from another thread raises
  `ProgrammingError`. With `check_same_thread=False`, a connection sends one request at a time, so threads sharing it
  never mix up its requests; transactions from several threads on one connection still mix, as in `sqlite3`.
- **Connections share one pool of HTTP connections** per process, with keep-alive. Pass `http_client=` an
  `httpx.Client` of your own to use another.

## Timeouts and errors

Every request to a server has a timeout: 5 seconds to connect, 30 to send and to receive the answer, 5 to get a
pooled HTTP connection. Change them with `http_timeout=`, a number of seconds for all of them or an `httpx.Timeout`.
`timeout=`, `sqlite3`'s busy wait, is accepted and ignored on a server, which waits for locks itself.

The exceptions are `sqlite3`'s classes, with `sqlite3`'s messages, `sqlite_errorcode` and `sqlite_errorname`. The
server's own error code is in `hrana_code`, the HTTP status in `http_status`. Three subclasses of
`sqlite3.OperationalError` tell server problems apart:

- `pylibsql.ConnectionLostError`: the server could not be reached, or the connection broke or timed out before the
  answer came. A request that may have reached the server is never sent again, since it may have run: check, and
  retry yourself if it is safe. The connection stays usable.
- `pylibsql.StreamExpiredError`: the server dropped the connection's stream while a transaction was open (after 10
  idle seconds, or after the transaction held the write lock too long). The transaction is gone; run it again.
- `pylibsql.TransactionTimeoutError`: the server rolled back a transaction that held the write lock too long.

### Read-only connections

`?mode=ro` refuses writes as `sqlite3` does on a read-only file: `OperationalError("attempt to write a readonly
database")`. pylibsql asks the server whether a statement writes before it first runs it (one extra round trip per
statement text, then remembered), since the server has no read-only mode of its own; `executescript()` is refused on
such a connection. For a guarantee the server enforces, use a read-only token.

## SQLAlchemy

With the `sqlalchemy` extra, `sqlite+libsql://` URLs work in `create_engine()`, so a SQLAlchemy or SQLModel app moves
to a libSQL server by changing its URL:

```python
from sqlalchemy import create_engine

engine = create_engine("sqlite+libsql://127.0.0.1:8080")  # http://
engine = create_engine(f"sqlite+libsql://db.example.com?secure=true&authToken={token}")  # https://
engine = create_engine("sqlite+libsql:///app.db")  # a local file, through stdlib sqlite3
```

- `secure=true` connects over HTTPS; without it, over plain HTTP. `authToken` is the token, `mode=ro` opens it
  read-only, and `sqlite3`'s arguments (`check_same_thread`, `isolation_level`, ...) go to `connect()` as with
  `sqlite://`. The token can also go in `connect_args={"auth_token": ...}`.
- A read-only token needs `mode=ro`: without it, connecting fails with the server's `OperationalError`, since the
  dialect turns foreign keys off on a connection that may write, and the server refuses that to the token. With
  `mode=ro` it leaves them as the server has them (on), which changes nothing for reads. `libsql-server` refuses such
  a token some other PRAGMAs too, even to read them (`foreign_key_list`, so reflecting foreign keys fails there).
- The dialect is SQLAlchemy's own `pysqlite` one, with these differences on a server: connections are pooled in a
  `QueuePool` and may move between threads; foreign keys are off, as in SQLite (the server turns them on), so
  Alembic's batch mode can recreate a table others refer to, and a `connect` listener turns them on as with SQLite; the SQLite version (`server_version_info`, `RETURNING`) is the server's;
  `regexp` and `floor()` come from the server instead of Python functions; the isolation levels are `SERIALIZABLE`
  and `AUTOCOMMIT`, since the server refuses `PRAGMA read_uncommitted`.
- The ORM, `sqlite.insert(...).on_conflict_do_update()`, `RETURNING`, `connect` event listeners (for `PRAGMA
  foreign_keys = ON`), reflection and Alembic migrations in batch mode work; the tests run them against
  `libsql-server`, along with SQLAlchemy's dialect compliance suite (all but schemas and temporary tables, which
  the server refuses).
- [sqlalchemy-libsql](https://pypi.org/project/sqlalchemy-libsql/) registers the same `sqlite+libsql` name and takes
  the same URLs. With both installed, either one may win: uninstall the other, or pick this one with
  `sqlalchemy.dialects.registry.register("sqlite.libsql", "pylibsql.sqlalchemy", "SQLiteDialect_libsql")`.

### Async SQLAlchemy

`sqlite+aiolibsql://` URLs work in `create_async_engine()`, on [`aconnect()`](#async), for `AsyncSession`, SQLModel's
async session and Alembic's `async` template. The same extra installs it:

```python
import asyncio

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

engine = create_async_engine("sqlite+aiolibsql://127.0.0.1:8080")


async def main():
    async with AsyncSession(engine) as session:
        print((await session.execute(text("SELECT sqlite_version()"))).scalar_one())
    await engine.dispose()


asyncio.run(main())
```

- **URLs** take the same parameters as `sqlite+libsql://`: `secure=true`, `authToken`, `mode=ro`. What is said above
  about read-only tokens, foreign keys, isolation levels and the server's functions holds here too.
- **Local files**: `sqlite+aiolibsql:///app.db` opens one with [aiosqlite](https://pypi.org/project/aiosqlite/), as
  SQLAlchemy's `sqlite+aiosqlite` does, so an app moves between a file and a server by changing its URL. Install
  `aiosqlite` for that; a server doesn't need it.
- **Connections are pooled** in an `AsyncAdaptedQueuePool`. `check_same_thread`, which many apps pass for SQLite, is
  accepted and changes nothing on a server.
- **`connect` listeners** go on `engine.sync_engine`, and get a blocking connection (`cursor()`, `execute()`), as with
  SQLAlchemy's other async dialects. Its `driver_connection` is the `pylibsql.AsyncConnection`.
- **`stream()`** works, but the rows still come from the server all at once.
- **A cancelled request** rolls back its transaction, and the server frees the write lock at once.

## Differences from sqlite3

A local path or a `file:` URI opens stdlib `sqlite3` itself, so everything below is about server URLs only. The test
suite runs the same tests, CPython's own sqlite3 tests among them, on stdlib `sqlite3`, on pylibsql with a file and on
pylibsql with `libsql-server`; these are the differences it found, each pinned down by a test. Not supported yet on a
server: `detect_types` and converters, and a `factory`.

### What the server refuses

- **Files, journal and locking are the server's.** `PRAGMA journal_mode = …`, `busy_timeout = …`,
  `synchronous = …`, `cache_size = …`, `temp_store = …`, `wal_checkpoint`, `optimize`, `incremental_vacuum`,
  `VACUUM`, `VACUUM INTO`, `ANALYZE` and `ATTACH` fail with `OperationalError: unsupported statement: …`. Reading
  them works: `journal_mode` is `wal`, `synchronous` is 1 (NORMAL), and `busy_timeout` is 100, since the server
  waits for locks itself.
- **Only three connection settings can be changed:** `PRAGMA foreign_keys`, `defer_foreign_keys` and `user_version`.
  Others, such as `query_only`, `recursive_triggers` and `case_sensitive_like`, are refused.
- **No temporary tables, views or triggers:** `CREATE TEMP …` is refused. Use a CTE (`WITH …`), or a regular table
  with a name of its own that you drop when done.
- **Python can't run inside the server.** `create_function`, `create_aggregate`, `create_window_function`,
  `create_collation`, `set_authorizer`, `set_progress_handler`, `interrupt`, `backup`, `serialize`, `deserialize`,
  `iterdump`, `blobopen`, `load_extension`, `enable_load_extension`, `getlimit` and `setlimit` raise
  `NotSupportedError`, saying why. Instead:
  - a Python function: use SQL's built-in ones, compute the value in Python before writing it (a normalized column
    to search on), or filter the rows in Python after reading them
  - `set_progress_handler` or `interrupt` to stop slow queries: `http_timeout` bounds how long a call waits (see
    [Timeouts and errors](#timeouts-and-errors)); the statement may still finish on the server
  - `backup`, `iterdump` or `serialize`: libsql-server serves an SQL dump of the database at `GET /dump`
  - `blobopen`: read and write whole values
- **`setconfig()` and `getconfig()`** take only `SQLITE_DBCONFIG_ENABLE_FKEY`.
- **Infinite floats** can't be sent or read: Hrana's JSON has no way to carry them, so they raise `DataError`. Store
  them as NULL or as text, or clamp them to `sys.float_info.max`.

### What behaves differently

- **Foreign keys are on by default**; SQLite has them off. Turn them off with `PRAGMA foreign_keys = OFF` or
  `connection.setconfig(sqlite3.SQLITE_DBCONFIG_ENABLE_FKEY, False)`. The SQLAlchemy dialect turns them off itself.
- **Errors carry primary codes only:** `sqlite_errorname` is `SQLITE_CONSTRAINT` where sqlite3 says
  `SQLITE_CONSTRAINT_UNIQUE`. Exception classes and messages match sqlite3, so tell constraints apart by the message
  (`UNIQUE constraint failed: t.x`).
- **A script with a syntax error runs nothing.** The server parses the whole `executescript()` script first, while
  sqlite3 runs the statements before the error. In a script, the syntax error may name the token after the `;`.
- **A lone word in a script is skipped:** after a script's first statement, the server skips a statement that is a
  single word or number (`asdf;`) and runs the rest; sqlite3 raises a syntax error.
- **Before Python 3.14, a sequence for named placeholders** (`execute("SELECT :a", (1,))`) works with a
  `DeprecationWarning`, as in that Python's sqlite3, but only if every placeholder is named: mixed with `?`, it raises
  the `ProgrammingError` that sqlite3 raises since 3.14.
- **On Python 3.12, sizes are checked as in 3.13:** a negative size for `fetchmany()` or `arraysize` raises
  `ValueError`, and `fetchmany(0)` returns no rows, where 3.12's sqlite3 returns all of them.
- **TCL-style parameter names** (`$a::b`, `$a(b)`) are refused.
- **Text that isn't valid UTF-8** (made with `CAST(? AS TEXT)` or `||` from bytes) can't be returned: the request
  fails with `OperationalError`. sqlite3 hands such text to `text_factory`. Keep bytes as BLOBs.
- **`timeout=` has no effect:** a second writer waits on the server for the lock instead of failing with
  "database is locked" after `timeout` seconds; the 5-second limit below bounds the wait.
- **Transactions hold the write lock for at most 5 seconds.** After that the server gives the lock to the next writer,
  and the transaction's next statement fails with `StreamExpiredError` or `TransactionTimeoutError` (both
  `OperationalError`). Keep transactions short, and don't wait on the network inside one: read and compute first,
  then write in one quick transaction.
- **The connection's stream expires after 10 idle seconds.** pylibsql opens a new one and sets `foreign_keys` back
  as it was, unless a transaction was open, which then fails with `StreamExpiredError`: nothing was committed, so run
  the transaction again. A `foreign_keys` change made inside
  `executescript()` is not remembered. `total_changes` counts per stream, so it starts again from 0.
- **`mode=ro`** (in the URL) is checked by pylibsql, not enforced by the server: before a statement first runs, the
  server's `describe` says whether it writes, and writes fail as in sqlite3. `executescript()` is refused on such a
  connection. For a guarantee, use a read-only token.
- **`set_trace_callback`** sees statements when the server's answer comes back; a script is traced whole if it
  succeeded and not at all if it failed.
- **`generate_series`** is built into the server; stdlib `sqlite3` usually lacks it.

### Hosted libSQL databases

The list above is `libsql-server`'s, which the test suite runs against. A hosted libSQL service runs its own build
and may draw the lines elsewhere; one checked by hand refused, on top of most of the above:

- **`PRAGMA user_version = N`**, with `OperationalError: SQL not allowed statement: …` (reading it works). Migration
  tools that record the schema version there need a table instead: one row, written in each migration's
  transaction.
- **Reading `PRAGMA schema_version`.**

and allowed what `libsql-server` refuses: `CREATE TEMP TABLE` (gone when the stream expires) and `ANALYZE`. Run the
SQL your application uses against the service once before relying on it.

FTS5 (with the trigram tokenizer), FTS4, R*Tree, JSON (`->`, `->>`, `json_each`, JSONB), generated columns, `STRICT`
tables, upsert, `RETURNING`, `WITH RECURSIVE`, window functions, savepoints, triggers, views, `ALTER TABLE` and the
schema PRAGMAs (`table_info`, `table_xinfo`, `index_list`, `foreign_key_list`, `foreign_key_check`,
`integrity_check`) work as with a local file.

## Development

```sh
uv sync
docker compose up -d   # for the tests: a libsql-server on 127.0.0.1:8080, and one with auth on 8081
uv run pytest
(cd compliance && uv run pytest)   # SQLAlchemy's dialect compliance suite; the async one is in CONTRIBUTING.md
pre-commit install     # gitleaks, ruff and ty on every commit
```

The tests that need a server skip when none is running. Point them at another one with `PYLIBSQL_TEST_URL`
(`PYLIBSQL_TEST_AUTH_URL` for the one with auth). CI runs everything on Python 3.12 to 3.15 against the same server
image.

How to contribute (issues, branches, commits, checks, releases) is in [CONTRIBUTING.md](CONTRIBUTING.md); changes
are listed in [CHANGELOG.md](CHANGELOG.md).

## License

MIT
