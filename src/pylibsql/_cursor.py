"""The DB-API cursor of a remote connection: runs statements on the connection's stream and hands out their rows."""

from __future__ import annotations

import operator
import sqlite3
from collections.abc import AsyncIterator, Callable, Generator, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

from pylibsql import _errors as errors
from pylibsql import _hrana as hrana
from pylibsql._params import bind, one_statement, placeholders
from pylibsql._row import Row

if TYPE_CHECKING:
    from pylibsql._connection import AsyncConnection, BaseConnection, Connection, ConnectionSteps

type Description = tuple[tuple[str, None, None, None, None, None, None], ...]
type Parameters = Sequence[object] | Mapping[str, object]

_DML_KEYWORDS = ("insert", "update", "delete", "replace")


_ARRAYSIZE: Any = object()  # fetchmany() without a size


class BaseCursor:
    """What `Cursor` and `AsyncCursor` share. Results are fetched whole when the statement runs, then handed out from
    memory."""

    row_factory: Callable[[Any, tuple[Any, ...]], Any] | None

    def __init__(self, connection: BaseConnection) -> None:
        self._connection = connection
        self._arraysize = 1
        self.row_factory = connection.row_factory
        self._description: Description | None = None
        self._rowcount = -1
        self._lastrowid: int | None = None
        self._rows: list[tuple[hrana.Value, ...]] = []
        self._position = 0
        self._closed = False
        self._busy = False

    @property
    def arraysize(self) -> int:
        return self._arraysize

    @arraysize.setter
    def arraysize(self, value: int) -> None:
        self._arraysize = _uint32(value, "Python int too large to convert to C uint32_t")

    @property
    def description(self) -> Description | None:
        """One 7-tuple per column of the last statement (only the name is set), or None if it returned no columns."""
        return self._description

    @property
    def rowcount(self) -> int:
        """Rows changed by the last INSERT, UPDATE, DELETE or REPLACE; -1 for any other statement, as in sqlite3."""
        return self._rowcount

    @property
    def lastrowid(self) -> int | None:
        """The connection's last inserted rowid after the last statement (None before the first one)."""
        return self._lastrowid

    def _execute(self, sql: str, parameters: Parameters) -> ConnectionSteps[None]:
        with self._in_use():
            yield from self._execute_steps(sql, parameters)

    def _execute_steps(self, sql: str, parameters: Parameters) -> ConnectionSteps[None]:
        self._check_open()
        if not isinstance(sql, str):
            raise TypeError(f"execute() argument 1 must be str, not {type(sql).__name__}")
        sql = one_statement(_checked(sql))
        args, named_args = bind(sql, parameters)
        statement = hrana.stmt(sql, args, named_args or None)
        result = yield from self._connection._run_statement(sql, hrana.execute_request(statement))
        self._reset()

        if isinstance(result, hrana.Error):
            if result.code == "SQL_NO_STATEMENT":  # empty, or only comments: a no-op, as in sqlite3
                self._lastrowid = self._connection._last_insert_rowid
                return
            raise errors.from_hrana(result, sql=sql)

        decoded = hrana.StmtResult.decode(result["result"])
        if decoded.columns:
            self._description = tuple((col.name or "", None, None, None, None, None, None) for col in decoded.columns)
        self._rows = decoded.rows
        if is_dml(sql):
            self._rowcount = decoded.affected_row_count
        if decoded.last_insert_rowid is not None:
            self._connection._last_insert_rowid = decoded.last_insert_rowid
        self._lastrowid = self._connection._last_insert_rowid

    def _executemany(self, sql: str, seq_of_parameters: Iterable[Parameters]) -> ConnectionSteps[None]:
        with self._in_use():
            yield from self._executemany_steps(sql, seq_of_parameters)

    def _executemany_steps(self, sql: str, seq_of_parameters: Iterable[Parameters]) -> ConnectionSteps[None]:
        self._check_open()
        if not isinstance(sql, str):
            raise TypeError(f"executemany() argument 1 must be str, not {type(sql).__name__}")
        self._reset()
        sql = one_statement(_checked(sql))
        connection = self._connection
        if not is_dml(sql) and placeholders(sql) is not None:
            yield from self._refuse_read_only(sql)

        steps: list[hrana.Json] = []
        failure: BaseException | None = None
        for parameters in seq_of_parameters:
            try:
                args, named_args = bind(sql, parameters)
            except Exception as e:  # noqa: BLE001 (raised below: sqlite3 has run the rows before this one)
                failure = e
                break
            condition = hrana.ok(len(steps) - 1) if steps else None
            steps.append(hrana.step(hrana.stmt(sql, args, named_args or None, want_rows=False), condition))

        requests = [hrana.batch_request(steps)] if steps else []
        begin = connection._begin_for(sql)
        if steps:
            yield from connection._refuse_writes(sql, begin)
        results = yield from connection._run_with(begin, requests)
        total = 0
        if results:
            (result,) = results
            if isinstance(result, hrana.Error):
                raise errors.from_hrana(result, sql=sql)
            batch = hrana.BatchResult.decode(result["result"])
            for step_result, step_error in zip(batch.step_results, batch.step_errors, strict=True):
                if step_error is not None:
                    raise errors.from_hrana(step_error, sql=sql)
                if step_result is not None:
                    total += step_result.affected_row_count
                    if step_result.last_insert_rowid is not None:
                        connection._last_insert_rowid = step_result.last_insert_rowid
        if failure is not None:
            raise failure
        if is_dml(sql):
            self._rowcount = total

    def _executescript(self, sql_script: str) -> ConnectionSteps[None]:
        self._check_open()
        if not isinstance(sql_script, str):
            raise TypeError(f"executescript() argument must be str, not {type(sql_script).__name__}")
        if "\0" in sql_script:
            raise ValueError("embedded null character")
        sql_script.encode()  # a lone surrogate raises UnicodeEncodeError, as in sqlite3
        if self._connection._read_only:
            raise sqlite3.NotSupportedError(
                "executescript() is not available on a read-only (mode=ro) remote libSQL connection: a script can't "
                "be checked for writes before it runs; use execute()"
            )
        script, last_rowid = yield from self._connection._run_script(sql_script)
        if not isinstance(last_rowid, hrana.Error):
            ((rowid,),) = hrana.StmtResult.decode(last_rowid["result"]).rows
            if isinstance(rowid, int):
                self._connection._last_insert_rowid = rowid
        if isinstance(script, hrana.Error):
            raise errors.from_hrana(script, sql=sql_script)

    @contextmanager
    def _in_use(self) -> Generator[None]:
        """Refuse a statement on this cursor while another is being prepared on it (from a parameter generator or
        a `__conform__`), as sqlite3 does."""
        if self._busy:
            raise sqlite3.ProgrammingError("Recursive use of cursors not allowed.")
        self._busy = True
        try:
            yield
        finally:
            self._busy = False

    def _refuse_read_only(self, sql: str) -> ConnectionSteps[None]:
        """sqlite3 refuses a read-only statement in executemany() (SQLite's flag: a query, BEGIN, empty SQL; DDL and
        PRAGMA assignments pass). Statements that start with INSERT, UPDATE, DELETE or REPLACE never are, so only
        the others cost this round trip."""
        (described,) = yield from self._connection._run_with([], [hrana.describe_request(sql)])
        if isinstance(described, hrana.Error):
            raise errors.from_hrana(described, sql=sql)
        if described["result"]["is_readonly"]:
            raise sqlite3.ProgrammingError("executemany() can only execute DML statements.")

    def _fetchone(self) -> Any:
        self._check_open()
        if self._position >= len(self._rows):
            return None
        row = self._rows[self._position]
        self._position += 1
        return self._make_row(row)

    def _fetchmany(self, size: int) -> list[Any]:
        count = self._arraysize if size is _ARRAYSIZE else _uint32(size, "Python int too large for C uint32_t")
        self._check_open()
        end = min(self._position + count, len(self._rows))
        rows = self._rows[self._position : end]
        self._position = end
        return [self._make_row(row) for row in rows]

    def _fetchall(self) -> list[Any]:
        self._check_open()
        rows = self._rows[self._position :]
        self._position = len(self._rows)
        return [self._make_row(row) for row in rows]

    def _next(self, end: type[Exception]) -> Any:
        """The next row, or `end` raised after the last one."""
        self._check_open()
        if self._position >= len(self._rows):
            raise end
        return self._fetchone()

    def _close(self) -> None:
        self._connection._check_thread()
        self._closed = True
        self._rows = []

    def setinputsizes(self, sizes: object, /) -> None:
        """Required by DB-API; does nothing, as in sqlite3."""

    def setoutputsize(self, size: object, column: object = None, /) -> None:
        """Required by DB-API; does nothing, as in sqlite3."""

    def _make_row(self, row: tuple[hrana.Value, ...]) -> Any:
        text_factory = self._connection.text_factory
        if text_factory is not str:  # the server sends text decoded; text_factory takes the UTF-8 bytes, as in sqlite3
            row = tuple(text_factory(value.encode()) if isinstance(value, str) else value for value in row)
        factory = self.row_factory
        if factory is None:
            return row
        if factory is sqlite3.Row:  # its C constructor takes only sqlite3 cursors: the same thing in Python
            factory = Row
        return factory(self, row)

    def _reset(self) -> None:
        self._description = None
        self._rowcount = -1
        self._rows = []
        self._position = 0

    def _check_open(self) -> None:
        self._connection._check_open()
        if self._closed:
            raise sqlite3.ProgrammingError("Cannot operate on a closed cursor.")


class Cursor(BaseCursor):
    """Like `sqlite3.Cursor`. Results are fetched whole when the statement runs, then handed out from memory."""

    _connection: Connection

    def __init__(self, connection: Connection) -> None:
        super().__init__(connection)

    @property
    def connection(self) -> Connection:
        return self._connection

    def execute(self, sql: str, parameters: Parameters = (), /) -> Cursor:
        self._connection._perform(self._execute(sql, parameters))
        return self

    def executemany(self, sql: str, seq_of_parameters: Iterable[Parameters], /) -> Cursor:
        """Run a DML statement once per parameter set, like sqlite3: in one round trip, as a Hrana batch whose
        every step runs only if the one before succeeded, so it stops at the first failing row. `rowcount` is the
        total; `lastrowid` is left as it was."""
        self._connection._perform(self._executemany(sql, seq_of_parameters))
        return self

    def executescript(self, sql_script: str, /) -> Cursor:
        """Run SQL statements separated by `;`, like sqlite3: in legacy mode an open transaction is committed
        first, then the script runs as written, in one round trip, stopping at the first error. Its rows are
        discarded, and the cursor is left as it was: description, rowcount, lastrowid, even rows not fetched yet."""
        self._connection._perform(self._executescript(sql_script))
        return self

    def fetchone(self) -> Any:
        return self._fetchone()

    def fetchmany(self, size: int = _ARRAYSIZE) -> list[Any]:
        """`size` defaults to `arraysize`, as in sqlite3."""
        return self._fetchmany(size)

    def fetchall(self) -> list[Any]:
        return self._fetchall()

    def __iter__(self) -> Iterator[Any]:
        return self

    def __next__(self) -> Any:
        return self._next(StopIteration)

    def close(self) -> None:
        self._close()


class AsyncCursor(BaseCursor):
    """`Cursor` for asyncio: `await` it where it runs or fetches, `async for` over its rows.

    The rows are in memory once the statement has run, so fetching them doesn't wait for anything yet; it is a
    coroutine so that streaming them later changes no code.
    """

    _connection: AsyncConnection

    def __init__(self, connection: AsyncConnection) -> None:
        super().__init__(connection)

    @property
    def connection(self) -> AsyncConnection:
        return self._connection

    async def execute(self, sql: str, parameters: Parameters = (), /) -> AsyncCursor:
        await self._connection._perform(self._execute(sql, parameters))
        return self

    async def executemany(self, sql: str, seq_of_parameters: Iterable[Parameters], /) -> AsyncCursor:
        """See `Cursor.executemany`."""
        await self._connection._perform(self._executemany(sql, seq_of_parameters))
        return self

    async def executescript(self, sql_script: str, /) -> AsyncCursor:
        """See `Cursor.executescript`."""
        await self._connection._perform(self._executescript(sql_script))
        return self

    async def fetchone(self) -> Any:
        return self._fetchone()

    async def fetchmany(self, size: int = _ARRAYSIZE) -> list[Any]:
        """`size` defaults to `arraysize`, as in sqlite3."""
        return self._fetchmany(size)

    async def fetchall(self) -> list[Any]:
        return self._fetchall()

    def __aiter__(self) -> AsyncIterator[Any]:
        return self

    async def __anext__(self) -> Any:
        return self._next(StopAsyncIteration)

    async def close(self) -> None:
        self._close()


def _checked(sql: str) -> str:
    """SQL that SQLite could take: no NUL, nothing that can't be UTF-8 (UnicodeEncodeError), as in sqlite3."""
    if "\0" in sql:
        raise sqlite3.ProgrammingError("the query contains a null character")
    sql.encode()
    return sql


def _uint32(value: object, overflow: str) -> int:
    """`value` as sqlite3 takes a row count: an int that fits a C uint32_t."""
    number = operator.index(value)  # ty: ignore[invalid-argument-type]
    if number < 0:
        raise ValueError("Cannot convert negative int")
    if number > 0xFFFFFFFF:
        raise OverflowError(overflow)
    return number


def is_dml(sql: str) -> bool:
    """Whether sqlite3 counts `rowcount` for this statement: it starts, after whitespace and comments, with INSERT,
    UPDATE, DELETE or REPLACE (so `WITH ... INSERT` does not count, exactly as in CPython)."""
    rest = _skip_whitespace_and_comments(sql)
    return rest[:7].lower().startswith(_DML_KEYWORDS)


def _skip_whitespace_and_comments(sql: str) -> str:
    position = 0
    length = len(sql)
    while position < length:
        if sql[position].isspace():
            position += 1
        elif sql.startswith("--", position):
            newline = sql.find("\n", position)
            if newline == -1:
                return ""
            position = newline + 1
        elif sql.startswith("/*", position):
            end = sql.find("*/", position + 2)
            if end == -1:
                return ""
            position = end + 2
        else:
            break
    return sql[position:]
