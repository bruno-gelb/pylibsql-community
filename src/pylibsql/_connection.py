"""The DB-API connection to a libSQL server: like `sqlite3.Connection`, over one Hrana stream."""

from __future__ import annotations

import asyncio
import operator
import sqlite3
import threading
from collections.abc import Callable, Iterable, Iterator, Sequence
from types import TracebackType
from typing import Any, Literal, NamedTuple, Self

from pylibsql import _errors as errors
from pylibsql import _hrana as hrana
from pylibsql._cursor import AsyncCursor, Cursor, Parameters, is_dml
from pylibsql._params import expand
from pylibsql._steps import Steps, arun, run
from pylibsql._stream import AsyncStream, BaseStream, Stream

type Autocommit = bool | int  # True, False or sqlite3.LEGACY_TRANSACTION_CONTROL

_ISOLATION_LEVELS = ("", "DEFERRED", "IMMEDIATE", "EXCLUSIVE")
_WRITES_CACHE_SIZE = 256
_DBCONFIG_OPS = {getattr(sqlite3, name): name for name in dir(sqlite3) if name.startswith("SQLITE_DBCONFIG_")}


def _unsupported(name: str, reason: str) -> Callable[..., Any]:
    """A sqlite3.Connection method a server can't provide: it raises NotSupportedError, saying why."""

    def method(self: BaseConnection, *args: object, **kwargs: object) -> Any:
        self._check_open()
        raise sqlite3.NotSupportedError(f"{name}() is not available on a remote libSQL connection: {reason}")

    method.__name__ = method.__qualname__ = name
    method.__doc__ = f"Not available on a server: {reason}. Raises NotSupportedError."
    return method


def check_autocommit(value: object) -> Autocommit:
    if value is True or value is False:
        return value
    if type(value) is int and value == sqlite3.LEGACY_TRANSACTION_CONTROL:
        return sqlite3.LEGACY_TRANSACTION_CONTROL
    raise ValueError("autocommit must be True, False, or sqlite3.LEGACY_TRANSACTION_CONTROL")


def check_isolation_level(value: object) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise TypeError("isolation_level must be str or None")
    if "\0" in value:
        raise ValueError("embedded null character")
    level = str.upper(value)  # not a subclass's own upper()
    if level not in _ISOLATION_LEVELS:
        raise ValueError("isolation_level string must be '', 'DEFERRED', 'IMMEDIATE', or 'EXCLUSIVE'")
    return level


class Run(NamedTuple):
    """Requests to run on the connection's stream: the arguments of `Stream.run`."""

    requests: Sequence[hrana.Json]
    session: bool


type ConnectionSteps[Result] = Steps[Run, list[hrana.StreamResult], Result]


class BaseConnection:
    """What `Connection` and `AsyncConnection` share: the state, and the logic as steps (see `_steps.py`).

    Statements run on the server, on the connection's own stream (see `_stream.py`), so a transaction begun with
    `BEGIN IMMEDIATE` in one call is still open in the next.

    Transactions follow sqlite3 (Python 3.12+) in all three modes:

    - `autocommit=True`: SQL runs as written; `commit()` and `rollback()` do nothing.
    - `autocommit=False`: a transaction is always open; `commit()` and `rollback()` end it and open the next. The
      `BEGIN` is sent with the next statement rather than at once, so an idle connection holds no transaction on
      the server (which would expire with its stream); what the code sees is the same.
    - `autocommit=LEGACY_TRANSACTION_CONTROL` (the default): `BEGIN <isolation_level>` is sent before an INSERT,
      UPDATE, DELETE or REPLACE outside a transaction, and `commit()` ends it; `isolation_level=None` turns this off.
    """

    # the DB-API's optional extension, as on sqlite3.Connection: `connection.IntegrityError` and the rest
    Warning = sqlite3.Warning
    Error = sqlite3.Error
    InterfaceError = sqlite3.InterfaceError
    DatabaseError = sqlite3.DatabaseError
    DataError = sqlite3.DataError
    OperationalError = sqlite3.OperationalError
    IntegrityError = sqlite3.IntegrityError
    InternalError = sqlite3.InternalError
    ProgrammingError = sqlite3.ProgrammingError
    NotSupportedError = sqlite3.NotSupportedError

    row_factory: Callable[[Any, tuple[Any, ...]], Any] | None
    text_factory: Callable[[bytes], Any]
    """Makes TEXT values from their UTF-8 bytes, as in sqlite3: `str` (the default), `bytes`, or any callable."""

    def __init__(
        self,
        stream: BaseStream,
        *,
        autocommit: Autocommit = sqlite3.LEGACY_TRANSACTION_CONTROL,
        isolation_level: str | None = "",
        check_same_thread: bool = True,
        read_only: bool = False,
    ) -> None:
        self._stream = stream
        self._read_only = read_only
        self._writes: dict[str, bool] = {}  # per statement: whether the server says it writes (mode=ro)
        self._trace: Callable[[str], object] | None = None
        self._check_same_thread = check_same_thread
        self._thread = threading.get_ident()
        self._autocommit = check_autocommit(autocommit)
        self._isolation_level = check_isolation_level(isolation_level)
        self._pending_begin = self._autocommit is False  # sqlite3 opens the transaction in connect()
        self.row_factory = None
        self.text_factory = str
        self._last_insert_rowid = 0  # SQLite's value on a new connection
        self._closed = False

    @property
    def in_transaction(self) -> bool:
        """Whether a transaction is open, as of the last statement."""
        self._check_closed()
        return self._stream.in_transaction or self._pending_begin

    def _get_autocommit(self) -> Autocommit:
        self._check_open()
        return self._autocommit

    def _get_isolation_level(self) -> str | None:
        self._check_closed()
        return self._isolation_level

    def _set_autocommit(self, value: Autocommit) -> ConnectionSteps[None]:
        """As in sqlite3: True commits an open transaction, False opens one, LEGACY_TRANSACTION_CONTROL leaves
        whatever is open as it is."""
        self._check_open()
        value = check_autocommit(value)
        if value is True:
            if self._stream.in_transaction:
                yield from self._run_plain("COMMIT")
            elif self._pending_begin:
                self._trace_sql("COMMIT")  # sqlite3 commits the transaction it holds open
            self._pending_begin = False
        elif value is False:
            if not self.in_transaction:
                self._pending_begin = True
                self._trace_sql("BEGIN")
        elif self._pending_begin:
            # leaving False mode: its transaction is a real one from now on (traced already, when it began)
            yield from self._run_plain("BEGIN", trace=False)
            self._pending_begin = False
        self._autocommit = value

    def _set_isolation_level(self, value: str | None) -> ConnectionSteps[None]:
        """As in sqlite3: setting None commits an open transaction first."""
        self._check_open()
        level = check_isolation_level(value)
        if level is None:
            yield from self._end("COMMIT")
        self._isolation_level = level

    def _start_closing(self) -> bool:
        """Mark the connection closed; False if it already was. The stream is closed next."""
        self._check_thread()
        if self._closed:
            return False
        if self._autocommit is False:
            self._trace_sql("ROLLBACK")  # sqlite3 rolls back explicitly here; the server discards it with the stream
        self._closed = True
        self._pending_begin = False
        return True

    def _exit(self, kind: type[BaseException] | None) -> ConnectionSteps[None]:
        """The end of a `with` block on the connection."""
        self._check_open()
        if self._autocommit is not True:
            yield from self._end("COMMIT" if kind is None else "ROLLBACK")

    def _total_changes(self) -> ConnectionSteps[int]:
        self._check_open()
        (result,) = yield from self._run_with([], [_query("SELECT total_changes()")], internal=1)
        if isinstance(result, hrana.Error):
            raise errors.from_hrana(result)
        ((changes,),) = hrana.StmtResult.decode(result["result"]).rows
        return changes if isinstance(changes, int) else 0

    def set_trace_callback(self, trace_callback: Callable[[str], object] | None, /) -> None:
        """Call `trace_callback` with each statement that runs, its parameters written in, as sqlite3 does (also
        for the BEGIN, COMMIT and ROLLBACK it sends itself); None turns it off. Exceptions it raises are ignored.

        The statements are traced when the server's answer comes back. A statement the server refused to prepare
        (a syntax error, a missing table) is not traced, as in sqlite3; for a script, every statement is traced if
        the script succeeded, none if it failed.
        """
        self._check_open()
        self._trace = trace_callback

    def _getconfig(self, op: int) -> ConnectionSteps[bool]:
        self._check_open()
        self._check_config(op)
        (result,) = yield from self._run_with([], [_query("PRAGMA foreign_keys")], internal=1)
        if isinstance(result, hrana.Error):
            raise errors.from_hrana(result)
        ((enabled,),) = hrana.StmtResult.decode(result["result"]).rows
        return bool(enabled)

    def _setconfig(self, op: int, enable: bool) -> ConnectionSteps[None]:
        self._check_open()
        self._check_config(op)
        yield from self._run_plain(f"PRAGMA foreign_keys = {'ON' if enable else 'OFF'}", trace=False)

    def _check_config(self, op: int) -> None:
        op = operator.index(op)
        if op == sqlite3.SQLITE_DBCONFIG_ENABLE_FKEY:
            return
        if op not in _DBCONFIG_OPS:
            raise ValueError(f"unknown config 'op': {op}")
        raise sqlite3.NotSupportedError(
            f"setconfig() and getconfig() take only SQLITE_DBCONFIG_ENABLE_FKEY on a remote libSQL connection, "
            f"not {_DBCONFIG_OPS[op]}"
        )

    create_function = _unsupported("create_function", "Python functions can't run inside the server")
    create_aggregate = _unsupported("create_aggregate", "Python functions can't run inside the server")
    create_window_function = _unsupported("create_window_function", "Python functions can't run inside the server")
    create_collation = _unsupported("create_collation", "Python functions can't run inside the server")
    set_authorizer = _unsupported("set_authorizer", "the server doesn't call back into Python")
    set_progress_handler = _unsupported(
        "set_progress_handler", "the server doesn't call back into Python; http_timeout bounds how long a call waits"
    )
    interrupt = _unsupported(
        "interrupt", "a statement running on the server can't be interrupted; http_timeout bounds how long a call waits"
    )
    backup = _unsupported("backup", "there is no local database file; export the database from the server")
    serialize = _unsupported("serialize", "there is no local database file; export the database from the server")
    deserialize = _unsupported("deserialize", "there is no local database file to replace")
    iterdump = _unsupported("iterdump", "not implemented for a server yet; export the database from the server")
    blobopen = _unsupported("blobopen", "incremental blob I/O needs a local database; read and write whole values")
    load_extension = _unsupported("load_extension", "extensions are loaded by the server, not by its clients")
    enable_load_extension = _unsupported(
        "enable_load_extension", "extensions are loaded by the server, not by its clients"
    )
    getlimit = _unsupported("getlimit", "the server's limits are set on the server")
    setlimit = _unsupported("setlimit", "the server's limits are set on the server")

    def _run_statement(self, sql: str, request: hrana.Json) -> ConnectionSteps[hrana.StreamResult]:
        """Run one statement, preceded by the BEGIN the transaction mode calls for, in the same round trip."""
        begin = self._begin_for(sql)
        yield from self._refuse_writes(sql, begin)
        (result,) = yield from self._run_with(begin, [request])
        return result

    def _refuse_writes(self, sql: str, begin: list[hrana.Json]) -> ConnectionSteps[None]:
        """On a read-only (`mode=ro`) connection, refuse a statement that writes, as SQLite does: with
        "attempt to write a readonly database". The server's `describe` says which statements write; its answer is
        kept per statement, so only the first run of each costs a round trip."""
        if not self._read_only:
            return
        writes = self._writes.get(sql)
        if writes is None:
            self._check_open()
            (described,) = yield from self._ask_server([hrana.describe_request(sql)])
            if isinstance(described, hrana.Error):
                return  # the statement itself will fail, with the error it should
            writes = not described["result"]["is_readonly"]
            if len(self._writes) >= _WRITES_CACHE_SIZE:
                self._writes.clear()
            self._writes[sql] = writes
        if writes:
            if begin:  # sqlite3 has begun the transaction when the write fails
                yield from self._run_with(begin, [])
            error = sqlite3.OperationalError("attempt to write a readonly database")
            error.sqlite_errorcode = sqlite3.SQLITE_READONLY
            error.sqlite_errorname = "SQLITE_READONLY"
            raise error

    def _run_script(self, sql_script: str) -> ConnectionSteps[list[hrana.StreamResult]]:
        """Run a script as sqlite3's executescript() does: in legacy mode an open transaction is committed first;
        nothing else is added. The script's own statements decide the rest."""
        prefix: list[hrana.Json] = []
        if self._autocommit is False and self._pending_begin:
            prefix = [_execute("BEGIN")]  # the transaction autocommit=False keeps open
        elif self._autocommit == sqlite3.LEGACY_TRANSACTION_CONTROL and self._stream.in_transaction:
            prefix = [_execute("COMMIT")]
        requests = [hrana.sequence_request(sql_script), _query("SELECT last_insert_rowid()")]
        return (yield from self._run_with(prefix, requests, internal=1))

    def _run_with(
        self, prefix: list[hrana.Json], requests: list[hrana.Json], *, internal: int = 0
    ) -> ConnectionSteps[list[hrana.StreamResult]]:
        """Run the requests after transaction control (`prefix`) in one round trip; raise if the prefix fails. The
        last `internal` requests are pylibsql's own, not traced."""
        self._check_open()
        if not prefix and not requests:
            return []
        # a PRAGMA after our BEGIN runs inside a transaction: not a session setting to replay
        sent = [*prefix, *requests]
        results = yield from self._ask_server(sent, session=not prefix)
        if self._trace is not None:
            # the BEGIN that autocommit=False sends late was traced when sqlite3 would have sent it
            deferred = len(prefix) if self._autocommit is False and self._pending_begin else 0
            self._call_trace(sent[deferred : len(sent) - internal], results[deferred:])
        for result in results[: len(prefix)]:
            if isinstance(result, hrana.Error):
                raise errors.from_hrana(result)
        if prefix:
            self._pending_begin = False
        return results[len(prefix) :]

    def _ask_server(
        self, requests: list[hrana.Json], *, session: bool = True
    ) -> ConnectionSteps[list[hrana.StreamResult]]:
        """Run the requests on the stream. The server may lose the transaction meanwhile: with the stream, if the call
        fails as a whole (the connection broke, the stream expired, the task was cancelled), or because it held the
        write lock too long. With `autocommit=False` the next one opens right away then: otherwise the statements that
        follow would run, and commit, outside any."""
        try:
            results = yield Run(requests, session)
        except BaseException:
            self._pending_begin = self._autocommit is False
            raise
        if self._autocommit is False and any(map(_timed_out, results)):
            self._pending_begin = True
        return results

    def _begin_for(self, sql: str) -> list[hrana.Json]:
        if self._stream.in_transaction or self._autocommit is True:
            return []
        if self._autocommit is False:
            return [_execute("BEGIN")] if self._pending_begin else []
        if self._isolation_level is not None and is_dml(sql):
            return [_execute(f"BEGIN {self._isolation_level}")]
        return []

    def _end(self, statement: Literal["COMMIT", "ROLLBACK"]) -> ConnectionSteps[None]:
        self._check_open()
        if self._autocommit is True:
            return
        if self._autocommit is False:
            # sqlite3 sends it unconditionally here: after an explicit COMMIT, commit() raises "no transaction is
            # active". A BEGIN not sent yet stands for an empty transaction, which ends without a round trip.
            if self._pending_begin:
                self._trace_sql(statement)  # what sqlite3 would have sent, for the trace callback
            else:
                yield from self._run_plain(statement)
            self._pending_begin = True
            self._trace_sql("BEGIN")
        elif self._stream.in_transaction:
            yield from self._run_plain(statement)

    def _run_plain(self, sql: str, *, trace: bool = True) -> ConnectionSteps[None]:
        """Run transaction control SQL as is, raising if it fails."""
        (result,) = yield from self._run_with([], [_execute(sql)], internal=0 if trace else 1)
        if isinstance(result, hrana.Error):
            raise errors.from_hrana(result)

    def _call_trace(self, requests: list[hrana.Json], results: list[hrana.StreamResult]) -> None:
        for request, result in zip(requests, results, strict=False):
            for sql in _statements_run(request, result):
                self._trace_sql(sql)

    def _trace_sql(self, sql: str) -> None:
        callback = self._trace
        if callback is None:
            return
        try:
            callback(sql)
        except Exception:  # noqa: BLE001, S110 (sqlite3 ignores them too)
            pass

    def _check_open(self) -> None:
        self._check_thread()
        self._check_closed()

    def _check_closed(self) -> None:
        if self._closed:
            raise sqlite3.ProgrammingError("Cannot operate on a closed database.")

    def _check_thread(self) -> None:
        """sqlite3's `check_same_thread`: by default only the thread that opened a connection may use it."""
        if self._check_same_thread and (current := threading.get_ident()) != self._thread:
            raise sqlite3.ProgrammingError(
                "SQLite objects created in a thread can only be used in that same thread. The object was created "
                f"in thread id {self._thread} and this is thread id {current}."
            )


class Connection(BaseConnection):
    """A connection to a database on a libSQL server, like `sqlite3.Connection`. See `BaseConnection` for how
    transactions work."""

    _stream: Stream

    def __init__(
        self,
        stream: Stream,
        *,
        autocommit: Autocommit = sqlite3.LEGACY_TRANSACTION_CONTROL,
        isolation_level: str | None = "",
        check_same_thread: bool = True,
        read_only: bool = False,
    ) -> None:
        super().__init__(
            stream,
            autocommit=autocommit,
            isolation_level=isolation_level,
            check_same_thread=check_same_thread,
            read_only=read_only,
        )

    def _perform[Result](self, steps: ConnectionSteps[Result]) -> Result:
        return run(steps, self._ask)

    def _ask(self, asked: Run) -> list[hrana.StreamResult]:
        return self._stream.run(asked.requests, session=asked.session)

    @property
    def autocommit(self) -> Autocommit:
        return self._get_autocommit()

    @autocommit.setter
    def autocommit(self, value: Autocommit) -> None:
        """As in sqlite3: True commits an open transaction, False opens one, LEGACY_TRANSACTION_CONTROL leaves
        whatever is open as it is."""
        self._perform(self._set_autocommit(value))

    @autocommit.deleter
    def autocommit(self) -> None:
        raise AttributeError("cannot delete autocommit attribute")

    @property
    def isolation_level(self) -> str | None:
        return self._get_isolation_level()

    @isolation_level.setter
    def isolation_level(self, value: str | None) -> None:
        """As in sqlite3: setting None commits an open transaction first."""
        self._perform(self._set_isolation_level(value))

    @isolation_level.deleter
    def isolation_level(self) -> None:
        raise AttributeError("cannot delete attribute")

    def cursor(self, factory: Callable[[Connection], Cursor] = Cursor) -> Cursor:
        self._check_open()
        return factory(self)

    def execute(self, sql: str, parameters: Parameters = (), /) -> Cursor:
        return self.cursor().execute(sql, parameters)

    def executemany(self, sql: str, parameters: Iterable[Parameters], /) -> Cursor:
        return self.cursor().executemany(sql, parameters)

    def executescript(self, sql_script: str, /) -> Cursor:
        return self.cursor().executescript(sql_script)

    def commit(self) -> None:
        """Commit the open transaction. Nothing with `autocommit=True`, as in sqlite3: a transaction opened with an
        explicit BEGIN there ends with an explicit COMMIT. With `autocommit=False` the next one opens right after."""
        self._perform(self._end("COMMIT"))

    def rollback(self) -> None:
        """Roll back the open transaction. Nothing with `autocommit=True`; with `autocommit=False` the next
        transaction opens right after."""
        self._perform(self._end("ROLLBACK"))

    def close(self) -> None:
        """Close the connection without committing: an open transaction is rolled back (the server discards it
        with the stream)."""
        if self._start_closing():
            self._stream.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self, kind: type[BaseException] | None, value: BaseException | None, traceback: TracebackType | None
    ) -> Literal[False]:
        """Like sqlite3: commit on success, roll back on an exception; nothing at all with `autocommit=True`. The
        connection stays open."""
        self._perform(self._exit(kind))
        return False

    @property
    def total_changes(self) -> int:
        """Rows changed by INSERT, UPDATE and DELETE statements on this connection, as SQLite counts them. Counted
        by the server per stream: it starts again from 0 when an expired stream is replaced."""
        return self._perform(self._total_changes())

    def getconfig(self, op: int, /) -> bool:
        """Only `SQLITE_DBCONFIG_ENABLE_FKEY` on a server, read as `PRAGMA foreign_keys`."""
        return self._perform(self._getconfig(op))

    def setconfig(self, op: int, enable: bool = True, /) -> None:
        """Only `SQLITE_DBCONFIG_ENABLE_FKEY` on a server, set as `PRAGMA foreign_keys`: like every session
        setting, it is set again on a new stream when an expired one is replaced."""
        self._perform(self._setconfig(op, enable))


class AsyncConnection(BaseConnection):
    """`Connection` for asyncio: the same behavior, with every call that waits for the server a coroutine.

    What can't be awaited as an attribute is a method here: `set_autocommit()`, `set_isolation_level()` and
    `total_changes()`.

    Tasks may share a connection: each call runs whole before the next one starts. They share its transaction too, so
    give each task that runs one a connection of its own. Only the thread that opened a connection may use it.
    """

    _stream: AsyncStream

    def __init__(
        self,
        stream: AsyncStream,
        *,
        autocommit: Autocommit = sqlite3.LEGACY_TRANSACTION_CONTROL,
        isolation_level: str | None = "",
        read_only: bool = False,
    ) -> None:
        super().__init__(stream, autocommit=autocommit, isolation_level=isolation_level, read_only=read_only)
        self._lock = asyncio.Lock()

    async def _perform[Result](self, steps: ConnectionSteps[Result]) -> Result:
        """One call at a time, not only one request: a call may take several, and decides what to send (a BEGIN or
        not) by what the one before left."""
        self._check_thread()  # before the lock, which is not safe between threads
        async with self._lock:
            return await arun(steps, self._ask)

    async def _ask(self, asked: Run) -> list[hrana.StreamResult]:
        return await self._stream.run(asked.requests, session=asked.session)

    @property
    def autocommit(self) -> Autocommit:
        """Read-only: changing it may take a round trip, so that is `await set_autocommit(...)`."""
        return self._get_autocommit()

    async def set_autocommit(self, value: Autocommit) -> None:
        """What setting `autocommit` does in sqlite3: True commits an open transaction, False opens one,
        LEGACY_TRANSACTION_CONTROL leaves whatever is open as it is."""
        await self._perform(self._set_autocommit(value))

    @property
    def isolation_level(self) -> str | None:
        """Read-only: changing it may take a round trip, so that is `await set_isolation_level(...)`."""
        return self._get_isolation_level()

    async def set_isolation_level(self, value: str | None) -> None:
        """What setting `isolation_level` does in sqlite3: None commits an open transaction first."""
        await self._perform(self._set_isolation_level(value))

    def cursor(self, factory: Callable[[AsyncConnection], AsyncCursor] = AsyncCursor) -> AsyncCursor:
        """Not a coroutine: it sends nothing."""
        self._check_open()
        return factory(self)

    async def execute(self, sql: str, parameters: Parameters = (), /) -> AsyncCursor:
        return await self.cursor().execute(sql, parameters)

    async def executemany(self, sql: str, parameters: Iterable[Parameters], /) -> AsyncCursor:
        return await self.cursor().executemany(sql, parameters)

    async def executescript(self, sql_script: str, /) -> AsyncCursor:
        return await self.cursor().executescript(sql_script)

    async def commit(self) -> None:
        """See `Connection.commit`."""
        await self._perform(self._end("COMMIT"))

    async def rollback(self) -> None:
        """See `Connection.rollback`."""
        await self._perform(self._end("ROLLBACK"))

    async def close(self) -> None:
        """Close the connection without committing, once the call that is running on it, if any, is done: an open
        transaction is rolled back (the server discards it with the stream)."""
        self._check_thread()
        async with self._lock:
            if self._start_closing():
                await self._stream.close()

    async def aclose(self) -> None:
        """`close()`, by the name `contextlib.aclosing()` calls."""
        await self.close()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self, kind: type[BaseException] | None, value: BaseException | None, traceback: TracebackType | None
    ) -> Literal[False]:
        """Like `with connection:` in sqlite3: commit on success, roll back on an exception (a cancelled task too);
        nothing at all with `autocommit=True`. The connection stays open."""
        await self._perform(self._exit(kind))
        return False

    async def total_changes(self) -> int:
        """See `Connection.total_changes`."""
        return await self._perform(self._total_changes())

    async def getconfig(self, op: int, /) -> bool:
        """See `Connection.getconfig`."""
        return await self._perform(self._getconfig(op))

    async def setconfig(self, op: int, enable: bool = True, /) -> None:
        """See `Connection.setconfig`."""
        await self._perform(self._setconfig(op, enable))


def _statements_run(request: hrana.Json, result: hrana.StreamResult) -> Iterator[str]:
    """The statements of a request that ran on the server, as sqlite3 traces them: with their parameters."""
    match request["type"]:
        case "execute":
            if _ran(result):
                yield _expanded(request["stmt"])
        case "batch" if not isinstance(result, hrana.Error):
            outcome = result["result"]
            for step, ok, error in zip(
                request["batch"]["steps"], outcome["step_results"], outcome["step_errors"], strict=True
            ):
                if ok is not None or (error is not None and _ran(hrana.Error.decode(error))):
                    yield _expanded(step["stmt"])
        case "sequence" if not isinstance(result, hrana.Error):
            yield from _split_script(request["sql"])


def _timed_out(result: hrana.StreamResult) -> bool:
    """Whether the server rolled the transaction back for holding the write lock too long."""
    if isinstance(result, hrana.Error):
        return result.code == "TRANSACTION_TIMEOUT"
    if result["type"] != "batch":
        return False
    return any(
        error is not None and error.get("code") == "TRANSACTION_TIMEOUT" for error in result["result"]["step_errors"]
    )


def _ran(result: hrana.StreamResult) -> bool:
    """Whether a statement ran, rather than being refused before it could (a parse error, a missing table)."""
    if not isinstance(result, hrana.Error):
        return True
    code = result.code or ""
    return code.startswith("SQLITE_") and code != "SQLITE_UNKNOWN"


def _expanded(statement: hrana.Json) -> str:
    named = {item["name"]: item["value"] for item in statement.get("named_args", ())}
    return expand(statement["sql"], statement.get("args", []), named)


def _split_script(script: str) -> Iterator[str]:
    """A script's statements as SQLite reads them one by one: each up to its `;`, with what comes before it."""
    start = 0
    for index, char in enumerate(script):
        if char == ";" and sqlite3.complete_statement(script[start : index + 1]):
            yield script[start : index + 1]
            start = index + 1
    if script[start:].strip():
        yield script[start:]


def _execute(sql: str) -> hrana.Json:
    return hrana.execute_request(hrana.stmt(sql, want_rows=False))


def _query(sql: str) -> hrana.Json:
    return hrana.execute_request(hrana.stmt(sql))
