"""Community sqlite3-compatible DB-API 2.0 driver for libSQL servers over HTTP (Hrana).

`connect()` takes what `sqlite3.connect()` takes. A `libsql://`, `https://` or `http://` URL connects to a libSQL
server; anything else (a path, `:memory:`, a `file:` URI) opens a plain stdlib `sqlite3` connection, so the same code
runs on a local file and on a server.

`aconnect()` opens the same connection to a server for asyncio.

The exceptions are stdlib sqlite3's own classes: `pylibsql.IntegrityError is sqlite3.IntegrityError`.
"""

import datetime
import sqlite3
from importlib.metadata import version
from os import PathLike
from sqlite3 import (
    LEGACY_TRANSACTION_CONTROL,
    Binary,
    DatabaseError,
    DataError,
    Date,
    DateFromTicks,
    Error,
    IntegrityError,
    InterfaceError,
    InternalError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    Time,
    TimeFromTicks,
    TimestampFromTicks,
    Warning,
    complete_statement,
    sqlite_version,
    sqlite_version_info,
)
from typing import Literal

import httpx

from pylibsql._connection import AsyncConnection, Connection
from pylibsql._cursor import AsyncCursor, Cursor
from pylibsql._errors import ConnectionLostError, StreamExpiredError, TransactionTimeoutError
from pylibsql._row import Row
from pylibsql._stream import AsyncStream, Stream
from pylibsql._transport import AsyncHttpTransport, HttpTransport
from pylibsql._url import is_remote, parse_remote

__version__ = version("pylibsql-community")

apilevel = "2.0"
threadsafety = 2
"""Threads may share the module and connections (with `check_same_thread=False`), but not cursors: a connection
serializes its own requests to the server."""
paramstyle = "qmark"

type AnyConnection = sqlite3.Connection | Connection
"""What `connect()` returns: a stdlib connection for a local database, a pylibsql one for a server."""


def connect(
    database: str | bytes | PathLike[str] | PathLike[bytes],
    *,
    timeout: float = 5.0,
    detect_types: int = 0,
    isolation_level: Literal["", "DEFERRED", "IMMEDIATE", "EXCLUSIVE"] | None = "",
    check_same_thread: bool = True,
    factory: type[sqlite3.Connection] | None = None,
    cached_statements: int = 128,
    uri: bool = False,
    autocommit: bool | int = LEGACY_TRANSACTION_CONTROL,
    auth_token: str | None = None,
    http_timeout: float | httpx.Timeout | None = None,
    http_client: httpx.Client | None = None,
) -> AnyConnection:
    """Open a connection: to a libSQL server for a `libsql://`, `https://`, `http://`, `wss://` or `ws://` URL,
    otherwise a stdlib `sqlite3` connection with these same arguments.

    For a server: `auth_token` (or `authToken` in the URL) is the database token; `http_timeout` the HTTP timeout
    (connect 5 s, read 30 s by default); `http_client` an `httpx.Client` to use instead of the shared one. `timeout`
    (SQLite's busy wait) and `cached_statements` mean nothing there and are ignored: the server does the waiting.
    """
    if not is_remote(database):
        if auth_token is not None or http_timeout is not None or http_client is not None:
            raise InterfaceError("auth_token, http_timeout and http_client are only for a libSQL server URL")
        options: dict[str, object] = {
            "timeout": timeout,
            "detect_types": detect_types,
            "isolation_level": isolation_level,
            "check_same_thread": check_same_thread,
            "cached_statements": cached_statements,
            "uri": uri,
            # typeshed types autocommit as bool, but sqlite3 also takes LEGACY_TRANSACTION_CONTROL (an int)
            "autocommit": autocommit,
        }
        if factory is not None:
            options["factory"] = factory
        return sqlite3.connect(database, **options)  # ty: ignore[no-matching-overload]

    if not isinstance(database, str):  # is_remote() is only true for str
        raise TypeError(f"database must be str, not {type(database).__name__}")
    if detect_types:
        raise NotSupportedError("detect_types is not supported on a libSQL server connection yet")
    if factory is not None:
        raise NotSupportedError("factory is not supported on a libSQL server connection")
    remote = parse_remote(database, auth_token)
    transport = HttpTransport(auth_token=remote.auth_token, timeout=http_timeout, client=http_client)
    return Connection(
        Stream(transport, remote.url),
        autocommit=autocommit,
        isolation_level=isolation_level,
        check_same_thread=check_same_thread,
        read_only=remote.read_only,
    )


async def aconnect(
    database: str,
    *,
    isolation_level: Literal["", "DEFERRED", "IMMEDIATE", "EXCLUSIVE"] | None = "",
    autocommit: bool | int = LEGACY_TRANSACTION_CONTROL,
    auth_token: str | None = None,
    http_timeout: float | httpx.Timeout | None = None,
    http_client: httpx.AsyncClient | None = None,
) -> AsyncConnection:
    """`connect()` for asyncio: a connection to a libSQL server whose calls are awaited, with no threads involved.

    The arguments mean what they mean in `connect()`; `http_client` is an `httpx.AsyncClient`, to use instead of the
    one that everything on the event loop shares. Only for a server URL: stdlib `sqlite3`, which opens local databases
    in `connect()`, would block the event loop.
    """
    if not is_remote(database):
        raise NotSupportedError(
            "aconnect() takes only a libSQL server URL: a local database is opened by stdlib sqlite3, which would "
            "block the event loop; use connect() in a thread, or aiosqlite"
        )
    remote = parse_remote(database, auth_token)
    transport = AsyncHttpTransport(auth_token=remote.auth_token, timeout=http_timeout, client=http_client)
    return AsyncConnection(
        AsyncStream(transport, remote.url),
        autocommit=autocommit,
        isolation_level=isolation_level,
        read_only=remote.read_only,
    )


Timestamp = datetime.datetime  # sqlite3's own, which its type stubs leave out

__all__ = [
    "LEGACY_TRANSACTION_CONTROL",
    "AnyConnection",
    "AsyncConnection",
    "AsyncCursor",
    "Binary",
    "Connection",
    "ConnectionLostError",
    "Cursor",
    "DataError",
    "DatabaseError",
    "Date",
    "DateFromTicks",
    "Error",
    "IntegrityError",
    "InterfaceError",
    "InternalError",
    "NotSupportedError",
    "OperationalError",
    "ProgrammingError",
    "Row",
    "StreamExpiredError",
    "Time",
    "TimeFromTicks",
    "Timestamp",
    "TimestampFromTicks",
    "TransactionTimeoutError",
    "Warning",
    "__version__",
    "aconnect",
    "apilevel",
    "complete_statement",
    "connect",
    "paramstyle",
    "sqlite_version",
    "sqlite_version_info",
    "threadsafety",
]
