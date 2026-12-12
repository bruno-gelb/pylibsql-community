# Changelog

All notable changes, newest first. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and
versions follow [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.4.0] - 2026-12-13

Async: `aconnect()`, and an async SQLAlchemy dialect on it.

### Added

- `aconnect()`: the same connection for asyncio, on `httpx.AsyncClient`, without threads. `AsyncConnection` and
  `AsyncCursor` behave like `Connection` and `Cursor`, with the calls awaited; `set_autocommit()`,
  `set_isolation_level()` and `total_changes()` are methods there. For server URLs only.
- An async SQLAlchemy dialect: `create_async_engine("sqlite+aiolibsql://...")`, on `aconnect()`, for `AsyncSession`,
  SQLModel and Alembic's `async` template. Local files work through `aiosqlite`, if it is installed.

### Changed

- The `sqlalchemy` extra installs `sqlalchemy[asyncio]`, which adds `greenlet`: the async dialect needs it.

### Fixed

- With `autocommit=False`, a new transaction opens after the server lost the open one (the connection broke, the
  stream expired, or the transaction held the write lock too long). Until now the statements that followed ran outside
  any transaction: each was committed on its own, and `rollback()` failed.
- Ctrl+C during a request no longer makes the next call on the connection fail.

## [0.3.0] - 2026-12-12

Python 3.12 and 3.13, not only 3.14 and newer.

### Added

- Python 3.12 and 3.13 are supported. A sequence for named placeholders works there with a `DeprecationWarning`, as
  in their `sqlite3`; since 3.14 it is a `ProgrammingError`.

## [0.2.1] - 2026-12-12

SQLAlchemy connects with a read-only token.

### Fixed

- The SQLAlchemy dialect connects with a read-only token when the URL has `mode=ro`: on such a connection it no longer
  runs `PRAGMA foreign_keys = OFF`, which the server refuses to the token. Without `mode=ro`, a read-only token is
  still refused on connect.
- The dialect no longer asks a server for `PRAGMA read_uncommitted`: the isolation level there is always
  `SERIALIZABLE`.

## [0.2.0] - 2026-12-11

The SQLAlchemy dialect: SQLAlchemy, SQLModel and Alembic apps move to a libSQL server by changing the URL.

### Added

- A SQLAlchemy dialect, `sqlite+libsql://` (the `sqlalchemy` extra): `secure` and `authToken` from the URL, a
  `QueuePool`, the server's SQLite version, no Python `regexp` and `floor` on a server.
- The dialect turns foreign keys off, as SQLite has them (the server turns them on), so Alembic's batch mode can
  recreate a table that others refer to.
- SQLAlchemy's dialect compliance suite and Alembic batch migrations, up and down, run in CI against `libsql-server`.
- `sqlite_version` and `sqlite_version_info`, `sqlite3`'s, for code that reads them from the driver module.

## [0.1.0] - 2026-12-11

The first usable release.

### Added

- `connect()`: a libSQL server URL (`libsql://`, `https://`, `http://`, `wss://`, `ws://`) talks Hrana 3 over HTTP;
  anything else opens stdlib `sqlite3` with the same arguments.
- A `sqlite3`-compatible connection and cursor: `execute`, `executemany` (one round trip), `executescript`, `fetch*`,
  iteration, `description`, `rowcount`, `lastrowid`, `arraysize`; qmark, numbered and named parameters, `sqlite3`
  adapters and `__conform__`, `text_factory`, `row_factory` and `Row`.
- The transaction modes of `sqlite3`: `autocommit` True, False and legacy, `isolation_level`, `with connection:`,
  `in_transaction`.
- `sqlite3`'s exception classes and messages for server errors, with `sqlite_errorcode`, `sqlite_errorname`,
  `hrana_code` and `http_status`; `ConnectionLostError`, `StreamExpiredError` and `TransactionTimeoutError`.
- One stream per connection, renewed after it expires, with `foreign_keys` set again.
- Thread safety (`threadsafety = 2`, `check_same_thread`), no blocking of other threads while waiting on the server,
  and timeouts on every request (`http_timeout`).
- `set_trace_callback`, `total_changes`, `setconfig`/`getconfig` for foreign keys, and `?mode=ro`.
- `NotSupportedError`, with the reason, for what a server can't do: user functions, collations, authorizers,
  progress handlers, `interrupt`, `backup`, `serialize`, `iterdump`, `blobopen`, extensions and limits.
- A conformance suite run on stdlib `sqlite3`, on pylibsql with a file and on pylibsql with `libsql-server`, CPython's
  own sqlite3 tests among it.

## [0.0.1] - 2026-12-11

### Added

- The package name on PyPI. No code yet.

[Unreleased]: https://github.com/bruno-gelb/pylibsql-community/compare/v0.4.0...HEAD
[0.4.0]: https://github.com/bruno-gelb/pylibsql-community/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/bruno-gelb/pylibsql-community/compare/v0.2.1...v0.3.0
[0.2.1]: https://github.com/bruno-gelb/pylibsql-community/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/bruno-gelb/pylibsql-community/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/bruno-gelb/pylibsql-community/compare/v0.0.1...v0.1.0
[0.0.1]: https://github.com/bruno-gelb/pylibsql-community/releases/tag/v0.0.1
