"""The SQLAlchemy dialects: `sqlite+libsql://` URLs, and `sqlite+aiolibsql://` for asyncio, for SQLAlchemy and SQLModel.

Registered as the `sqlite.libsql` and `sqlite.aiolibsql` entry points, so installing
`pylibsql-community[sqlalchemy]` is enough:

    create_engine("sqlite+libsql://127.0.0.1:8080")  # a local libsql-server, over http://
    create_engine("sqlite+libsql://db.example.com?secure=true&authToken=...")  # https://
    create_engine("sqlite+libsql:///app.db")  # a local file, through stdlib sqlite3
    create_async_engine("sqlite+aiolibsql://127.0.0.1:8080")  # the same, on aconnect()
    create_async_engine("sqlite+aiolibsql:///app.db")  # a local file, through aiosqlite (install it too)

The URL takes the same form as sqlalchemy-libsql's, which registers the same name: `secure=true` for https (http by
default), `authToken` for the token, `mode=ro` for a read-only connection. Without a host, it is a file path, and the
dialect is SQLAlchemy's own pysqlite one.

On a server connection the dialect doesn't add the `regexp` and `floor` functions in Python (the server has both), turns
foreign keys off (the server has them on, SQLite off) unless it is read-only, pools connections in a `QueuePool` and
reads the SQLite version from the server.

A read-only token needs `mode=ro` in the URL: the server refuses such a token the PRAGMA that turns foreign keys off.
"""

import asyncio
import sqlite3
from collections import deque
from collections.abc import Awaitable, Callable, Iterable, Iterator
from typing import Any
from urllib.parse import urlencode, urlunsplit

from sqlalchemy import exc, pool, util
from sqlalchemy.dialects.sqlite.aiosqlite import (
    AsyncAdapt_aiosqlite_connection,
    AsyncAdapt_aiosqlite_dbapi,
    SQLiteDialect_aiosqlite,
)
from sqlalchemy.dialects.sqlite.pysqlite import SQLiteDialect_pysqlite
from sqlalchemy.engine import URL, AdaptedConnection
from sqlalchemy.util import concurrency

import pylibsql
from pylibsql._connection import AsyncConnection, Autocommit, Connection
from pylibsql._cursor import AsyncCursor, Description, Parameters
from pylibsql._url import is_remote

# the pysqlite arguments SQLAlchemy takes from the URL, and secure (http or https); the rest of the query goes to the
# server URL, where pylibsql takes authToken and mode and refuses anything else
_CONNECT_ARGS = (
    ("timeout", float),
    ("isolation_level", str),
    ("detect_types", int),
    ("check_same_thread", bool),
    ("cached_statements", int),
    ("secure", bool),
)


def _version(text: str) -> tuple[int, ...]:
    return tuple(int(part) for part in text.split(".") if part.isdigit())


class SQLiteDialect_libsql(SQLiteDialect_pysqlite):
    driver = "libsql"
    supports_statement_cache = True

    _server_connection: type = Connection
    """What a connection to a server is; any other is a local one, which the dialect this one is based on handles."""
    _server_pool: type[pool.Pool] = pool.QueuePool

    @classmethod
    def import_dbapi(cls) -> Any:
        return pylibsql

    @classmethod
    def get_pool_class(cls, url: URL) -> type[pool.Pool]:
        if url.host:
            return cls._server_pool
        return super().get_pool_class(url)

    def create_connect_args(self, url: URL) -> Any:
        if not url.host:
            return super().create_connect_args(url)
        if url.username or url.password:
            raise exc.ArgumentError("Invalid libSQL URL: pass the token as authToken, not as a user name or password")
        options: dict[str, Any] = {}
        for key, type_ in _CONNECT_ARGS:
            if key in url.query:
                value = url.query[key]
                if not isinstance(value, str):
                    raise exc.ArgumentError(f"{key} is given more than once in the URL")
                options[key] = util.asbool(value) if type_ is bool else type_(value)
        scheme = "https" if options.pop("secure", False) else "http"
        netloc = f"{url.host}:{url.port}" if url.port else url.host
        query = sorted((key, value) for key, value in url.query.items() if key not in dict(_CONNECT_ARGS))
        server = urlunsplit((scheme, netloc, url.database or "", urlencode(query, doseq=True), ""))
        # a pooled connection moves between threads; pylibsql serializes the requests of each one itself
        options.setdefault("check_same_thread", False)
        return [server], options

    def on_connect(self) -> Callable[[Any], None]:
        local = super().on_connect()

        def connect(dbapi_connection: Any) -> None:
            if not isinstance(dbapi_connection, self._server_connection):
                local(dbapi_connection)
                return
            # the server turns foreign keys on, SQLite has them off: off, as with pysqlite, so code written for
            # sqlite:// runs the same (Alembic's batch mode drops tables that others refer to). A "connect" listener
            # that turns them on runs after this, as with SQLite.
            # Not with mode=ro: foreign keys only matter for writes, and the server refuses the PRAGMA to a read-only
            # token. Such a token without mode=ro fails here, on purpose: the server's refusal doesn't say whether the
            # token is read-only or writes are blocked for now, and going on would leave foreign keys on unnoticed.
            if not dbapi_connection._read_only:
                dbapi_connection.execute("PRAGMA foreign_keys = OFF")

        return connect

    def initialize(self, connection: Any) -> None:
        dbapi_connection = connection.connection.dbapi_connection
        if isinstance(dbapi_connection, self._server_connection):
            (version,) = dbapi_connection.execute("SELECT sqlite_version()").fetchone()
            self._server_version = _version(version)
            self._apply_server_version(self._server_version)
        super().initialize(connection)

    def _get_server_version_info(self, connection: Any) -> Any:
        server_version = getattr(self, "_server_version", None)
        if connection is not None and server_version is not None:
            return server_version
        return super()._get_server_version_info(connection)

    def _apply_server_version(self, version: tuple[int, ...]) -> None:
        """What SQLiteDialect sets from the local library's version, set again from the server's."""
        returning = version >= (3, 35)
        self.insert_returning = self.update_returning = self.delete_returning = returning
        if version < (3, 32, 0):
            self.insertmanyvalues_max_parameters = 999

    def get_isolation_level(self, dbapi_connection: Any) -> Any:
        if not isinstance(dbapi_connection, self._server_connection):
            return super().get_isolation_level(dbapi_connection)
        # always SERIALIZABLE (see set_isolation_level), so don't ask: SQLAlchemy reads it on an engine's first
        # connection, and libsql-server refuses PRAGMA read_uncommitted to a read-only token, even to read it
        return "SERIALIZABLE"

    def set_isolation_level(self, dbapi_connection: Any, level: Any) -> None:
        if not isinstance(dbapi_connection, self._server_connection):
            return super().set_isolation_level(dbapi_connection, level)
        # PRAGMA read_uncommitted only matters with a shared cache, and the server refuses to set it, so a server
        # connection is always SERIALIZABLE
        if level == "AUTOCOMMIT":
            dbapi_connection.isolation_level = None
        elif level == "SERIALIZABLE":
            dbapi_connection.isolation_level = ""
        else:
            raise exc.ArgumentError(
                f"Invalid value {level!r} for isolation_level on a libSQL server; valid values are SERIALIZABLE and "
                "AUTOCOMMIT"
            )

    def is_disconnect(self, e: Any, connection: Any, cursor: Any) -> bool:
        return isinstance(e, pylibsql.ConnectionLostError) or super().is_disconnect(e, connection, cursor)


# --- asyncio ---------------------------------------------------------------------------------------------------------

# SQLAlchemy's own code is blocking, also under its async API: it runs in a greenlet, and calls a DB-API connection that
# hands what is to be awaited to the event loop (await_). These classes are that connection, for an AsyncConnection.
# They don't build on SQLAlchemy's AsyncAdapt_dbapi_* classes, which changed between 2.0 and 2.1.

_await: Callable[[Awaitable[Any]], Any] = getattr(concurrency, "await_", None) or concurrency.await_only


class AsyncAdapt_libsql_cursor:
    """The rows come whole with the answer to `execute()`, so fetching them awaits nothing."""

    def __init__(self, connection: AsyncConnection, *, server_side: bool = False) -> None:
        self._cursor: AsyncCursor = connection.cursor()
        self._rows: deque[Any] = deque()
        self.server_side = server_side  # only what SQLAlchemy asks for with stream(): nothing differs

    @property
    def description(self) -> Description | None:
        return self._cursor.description

    @property
    def rowcount(self) -> int:
        return self._cursor.rowcount

    @property
    def lastrowid(self) -> int | None:
        return self._cursor.lastrowid

    @property
    def arraysize(self) -> int:
        return self._cursor.arraysize

    @arraysize.setter
    def arraysize(self, value: int) -> None:
        self._cursor.arraysize = value

    def execute(self, operation: str, parameters: Parameters | None = None) -> None:
        self._rows.clear()
        _await(self._cursor.execute(operation, () if parameters is None else parameters))
        self._rows.extend(_await(self._cursor.fetchall()))

    def executemany(self, operation: str, seq_of_parameters: Iterable[Parameters]) -> None:
        self._rows.clear()
        _await(self._cursor.executemany(operation, seq_of_parameters))

    def fetchone(self) -> Any:
        return self._rows.popleft() if self._rows else None

    def fetchmany(self, size: int | None = None) -> list[Any]:
        count = self.arraysize if size is None else size
        return [self._rows.popleft() for _ in range(min(count, len(self._rows)))]

    def fetchall(self) -> list[Any]:
        rows = list(self._rows)
        self._rows.clear()
        return rows

    def __iter__(self) -> Iterator[Any]:
        while self._rows:
            yield self._rows.popleft()

    def setinputsizes(self, *sizes: object) -> None:
        pass

    def close(self) -> None:
        self._rows.clear()

    async def _async_soft_close(self) -> None:
        """Called when a result is handed to async code with its rows still to be read: nothing to let go of."""


class AsyncAdapt_libsql_connection(AdaptedConnection):
    """The DB-API connection that "connect" listeners get. `driver_connection` is the `AsyncConnection`, and
    `run_async()` runs a coroutine function on it."""

    _connection: Any

    def __init__(self, connection: AsyncConnection) -> None:
        self._connection = connection

    @property
    def _read_only(self) -> bool:
        return self._connection._read_only

    @property
    def isolation_level(self) -> str | None:
        return self._connection.isolation_level

    @isolation_level.setter
    def isolation_level(self, value: str | None) -> None:
        _await(self._connection.set_isolation_level(value))

    @property
    def autocommit(self) -> Autocommit:
        return self._connection.autocommit

    @autocommit.setter
    def autocommit(self, value: Autocommit) -> None:
        _await(self._connection.set_autocommit(value))

    @property
    def in_transaction(self) -> bool:
        return self._connection.in_transaction

    def cursor(self, server_side: bool = False) -> AsyncAdapt_libsql_cursor:
        return AsyncAdapt_libsql_cursor(self._connection, server_side=server_side)

    def execute(self, operation: str, parameters: Parameters | None = None) -> AsyncAdapt_libsql_cursor:
        cursor = self.cursor()
        cursor.execute(operation, parameters)
        return cursor

    def create_function(self, *args: Any, **kwargs: Any) -> Any:
        return self._connection.create_function(*args, **kwargs)  # raises, saying why

    def commit(self) -> None:
        _await(self._connection.commit())

    def rollback(self) -> None:
        _await(self._connection.rollback())

    def close(self) -> None:
        _await(self._connection.close())

    def terminate(self) -> None:
        """Close a connection that was invalidated, or that the pool found garbage collected. In that case there may be
        no event loop to send anything on: the server closes the stream by itself then, after 10 idle seconds."""

        async def close() -> None:
            await asyncio.shield(self._connection.close())

        closing = close()
        try:
            _await(closing)
        except exc.MissingGreenlet:
            closing.close()
            self._connection._closed = True


class AsyncAdapt_libsql_dbapi:
    """The DB-API module SQLAlchemy sees: pylibsql, but for `connect()`."""

    def __getattr__(self, name: str) -> Any:
        return getattr(pylibsql, name)

    @property
    def has_stop(self) -> bool:
        """Whether a connection can be dropped without waiting: ours can, aiosqlite's since 0.22.1. SQLAlchemy's
        aiosqlite dialect, which ours is based on, asks."""
        try:
            return self._local.has_stop
        except exc.InvalidRequestError:  # no aiosqlite, no local connections
            return True

    @util.memoized_property
    def _local(self) -> Any:
        try:
            import aiosqlite
        except ImportError as error:
            raise exc.InvalidRequestError(
                "sqlite+aiolibsql:// opens a local database with aiosqlite, which is not installed: "
                "pip install aiosqlite"
            ) from error
        return AsyncAdapt_aiosqlite_dbapi(aiosqlite, sqlite3)

    def connect(self, *args: Any, **kwargs: Any) -> Any:
        creator = kwargs.pop("async_creator_fn", None)  # create_async_engine(async_creator=...)
        if creator is not None:
            connection = _await(creator(*args, **kwargs))
            if isinstance(connection, AsyncConnection):
                return AsyncAdapt_libsql_connection(connection)
            return AsyncAdapt_aiosqlite_connection(self._local, connection)
        if not (args and is_remote(args[0])):
            return self._local.connect(*args, **kwargs)
        # what connect() takes and ignores on a server; check_same_thread: an event loop stays in one thread anyway
        for name in ("timeout", "cached_statements", "uri", "check_same_thread"):
            kwargs.pop(name, None)
        if kwargs.pop("detect_types", 0):
            raise pylibsql.NotSupportedError("detect_types is not supported on a libSQL server connection yet")
        return AsyncAdapt_libsql_connection(_await(pylibsql.aconnect(*args, **kwargs)))


class SQLiteDialect_aiolibsql(SQLiteDialect_libsql, SQLiteDialect_aiosqlite):
    """`SQLiteDialect_libsql` on `aconnect()`. Where that one leaves a local database to the dialect it is based on,
    this one leaves it to SQLAlchemy's aiosqlite dialect."""

    driver = "aiolibsql"
    supports_statement_cache = True
    is_async = True
    has_terminate = True

    _server_connection = AsyncAdapt_libsql_connection
    _server_pool = pool.AsyncAdaptedQueuePool

    @classmethod
    def import_dbapi(cls) -> Any:
        return AsyncAdapt_libsql_dbapi()

    def get_driver_connection(self, connection: Any) -> Any:
        return connection.driver_connection

    def do_terminate(self, dbapi_connection: Any) -> None:
        dbapi_connection.terminate()


dialect = SQLiteDialect_libsql
