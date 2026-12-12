"""The SQLAlchemy dialect: `sqlite+libsql://` URLs, for SQLAlchemy and SQLModel.

Registered as the `sqlite.libsql` entry point, so installing `pylibsql-community[sqlalchemy]` is enough:

    create_engine("sqlite+libsql://127.0.0.1:8080")  # a local libsql-server, over http://
    create_engine("sqlite+libsql://db.example.com?secure=true&authToken=...")  # https://
    create_engine("sqlite+libsql:///app.db")  # a local file, through stdlib sqlite3

The URL takes the same form as sqlalchemy-libsql's, which registers the same name: `secure=true` for https (http by
default), `authToken` for the token, `mode=ro` for a read-only connection. Without a host, it is a file path, and the
dialect is SQLAlchemy's own pysqlite one.

On a server connection the dialect doesn't add the `regexp` and `floor` functions in Python (the server has both), turns
foreign keys off (the server has them on, SQLite off) unless it is read-only, pools connections in a `QueuePool` and
reads the SQLite version from the server.

A read-only token needs `mode=ro` in the URL: the server refuses such a token the PRAGMA that turns foreign keys off.
"""

from collections.abc import Callable
from typing import Any
from urllib.parse import urlencode, urlunsplit

from sqlalchemy import exc, pool, util
from sqlalchemy.dialects.sqlite.pysqlite import SQLiteDialect_pysqlite
from sqlalchemy.engine import URL

import pylibsql
from pylibsql._connection import Connection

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

    @classmethod
    def import_dbapi(cls) -> Any:
        return pylibsql

    @classmethod
    def get_pool_class(cls, url: URL) -> type[pool.Pool]:
        if url.host:
            return pool.QueuePool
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
            if not isinstance(dbapi_connection, Connection):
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
        if isinstance(dbapi_connection, Connection):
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
        if not isinstance(dbapi_connection, Connection):
            return super().get_isolation_level(dbapi_connection)
        # always SERIALIZABLE (see set_isolation_level), so don't ask: SQLAlchemy reads it on an engine's first
        # connection, and libsql-server refuses PRAGMA read_uncommitted to a read-only token, even to read it
        return "SERIALIZABLE"

    def set_isolation_level(self, dbapi_connection: Any, level: Any) -> None:
        if not isinstance(dbapi_connection, Connection):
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


dialect = SQLiteDialect_libsql
