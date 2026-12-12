"""Ported from CPython's Lib/test/test_sqlite3/test_regression.py (Python Software Foundation License), to run on
every backend.

Left out: converters and `detect_types` (not in 0.1.0), user functions and collations (refused on a server),
subclassed or re-initialised connections and cursors, calling a connection object, limits, and crash regressions
of sqlite3's C code that have nothing to check on a server (statement cache, finalisation, table locks).
"""

import sqlite3
from collections.abc import Callable, Iterator

import pytest

from pylibsql import AnyConnection

type Connect = Callable[..., AnyConnection]


@pytest.fixture
def con(connect: Connect) -> AnyConnection:
    return connect()


def test_pragma_user_version(con: AnyConnection) -> None:
    assert con.execute("pragma user_version").fetchall() == [(0,)]


def test_pragma_schema_version(con: AnyConnection) -> None:
    con.execute("pragma schema_version").fetchall()


def test_statement_reset(con: AnyConnection) -> None:
    cursors = [con.cursor() for _ in range(5)]
    cursors[0].execute("create table test(x)")
    for _ in range(10):
        cursors[0].executemany("insert into test(x) values (?)", [(x,) for x in range(10)])
    for i in range(5):
        cursors[i].execute(" " * i + "select x from test")  # noqa: S608 (constants)
    con.rollback()
    assert con.execute("select count(*) from test").fetchone() == (0,)


def test_column_name_with_spaces(con: AnyConnection) -> None:
    cur = con.cursor()
    cur.execute('select 1 as "foo bar [datetime]"')
    assert cur.description is not None
    assert cur.description[0][0] == "foo bar [datetime]"
    cur.execute('select 1 as "foo baz"')
    assert cur.description is not None
    assert cur.description[0][0] == "foo baz"


def test_on_conflict_rollback(con: AnyConnection) -> None:
    con.execute("create table foo(x, unique(x) on conflict rollback)")
    con.execute("insert into foo(x) values (1)")
    with pytest.raises(sqlite3.DatabaseError):
        con.execute("insert into foo(x) values (1)")
    con.execute("insert into foo(x) values (2)")
    con.commit()  # knows about the implicit ROLLBACK: no "no transaction is active"
    assert con.execute("select x from foo").fetchall() == [(2,)]


def test_workaround_for_buggy_sqlite_transfer_bindings(con: AnyConnection) -> None:
    con.execute("create table foo(bar)")
    con.execute("drop table foo")
    con.execute("create table foo(bar)")


def test_bind_mutating_list(con: AnyConnection) -> None:
    class X:
        def __conform__(self, protocol: object) -> str:
            parameters.clear()
            return "..."

    parameters: list[object] = [X(), 0]
    con.execute("create table foo(bar, baz integer)")
    with pytest.raises(IndexError):
        con.execute("insert into foo(bar, baz) values (?, ?)", parameters)


def test_error_msg_decode_error(con: AnyConnection, backend: str) -> None:
    sql = "select 'xxx' || ? || 'yyy' colname"
    # the server can't put text that isn't UTF-8 into JSON: it fails the request with HTTP 500 instead
    message = "invalid utf-8" if backend == "remote" else "Could not decode to UTF-8 column 'colname' with text 'xxx"
    with pytest.raises(sqlite3.OperationalError, match=message):
        con.execute(sql, (bytes([250]),)).fetchone()
    assert con.execute("select 1").fetchone() == (1,)


def test_set_isolation_level(con: AnyConnection) -> None:
    class CustomStr(str):
        __slots__ = ()

        def upper(self) -> str:
            return None  # ty: ignore[invalid-explicit-return]

    con.isolation_level = None
    for level in ("", "DEFERRED", "IMMEDIATE", "EXCLUSIVE"):
        con.isolation_level = level  # ty: ignore[invalid-assignment]
        con.isolation_level = level.lower()  # ty: ignore[invalid-assignment]
        con.isolation_level = level.capitalize()  # ty: ignore[invalid-assignment]
        con.isolation_level = CustomStr(level)  # ty: ignore[invalid-assignment]

    con.isolation_level = None
    con.isolation_level = "DEFERRED"
    for value, exc in [
        (1, TypeError),
        (b"", TypeError),
        ("abc", ValueError),
        ("IMMEDIATE\0EXCLUSIVE", ValueError),
        ("\xe9", ValueError),
    ]:
        with pytest.raises(exc):
            con.isolation_level = value  # ty: ignore[invalid-assignment]
        assert con.isolation_level == "DEFERRED"


def test_str_subclass(con: AnyConnection) -> None:
    class MyStr(str):
        __slots__ = ()

    assert con.execute("select ?", (MyStr("abc"),)).fetchone() == ("abc",)


def test_auto_commit(connect: Connect) -> None:
    con = connect(isolation_level=None)
    assert con.isolation_level is None
    assert not con.in_transaction


def test_pragma_autocommit(con: AnyConnection) -> None:
    cur = con.cursor()
    cur.execute("create table foo(bar)")
    cur.execute("insert into foo(bar) values (5)")
    cur.execute("pragma page_size")
    assert cur.fetchone() == (4096,)


@pytest.mark.blocking_only("a parameter generator can't await the cursor")
def test_recursive_cursor_use(con: AnyConnection) -> None:
    cur = con.cursor()
    cur.execute("create table a (bar)")
    cur.execute("create table b (baz)")

    def foo() -> Iterator[int]:
        cur.execute("insert into a (bar) values (?)", (1,))
        yield 1

    with pytest.raises(sqlite3.ProgrammingError, match="Recursive use of cursors not allowed"):
        cur.executemany("insert into b (baz) values (?)", ((i,) for i in foo()))


def test_invalid_isolation_level_type(connect: Connect) -> None:
    with pytest.raises(TypeError, match="isolation_level must be str or None"):
        connect(isolation_level=123)


@pytest.mark.parametrize("query", ["\0select 1", "select 1\0"])
def test_null_character(con: AnyConnection, query: str) -> None:
    with pytest.raises(sqlite3.ProgrammingError, match="null char"):
        con.execute(query)
    with pytest.raises(sqlite3.ProgrammingError, match="null char"):
        con.cursor().execute(query)


@pytest.mark.parametrize("query", ["select '\ud8ff'", "select '\udcff'"], ids=["high", "low"])  # noqa: PT014
def test_surrogates(con: AnyConnection, query: str) -> None:
    with pytest.raises(UnicodeEncodeError):
        con.execute(query)
    with pytest.raises(UnicodeEncodeError):
        con.cursor().execute(query)


def test_commit_cursor_reset(con: AnyConnection) -> None:
    con.executescript(
        """
        create table t(c);
        create table t2(c);
        insert into t values(0);
        insert into t values(1);
        insert into t values(2);
        """
    )
    assert con.isolation_level == ""
    rows = []
    for i, row in enumerate(con.execute("select c from t")):
        con.execute("insert into t2(c) values (?)", (i,))
        con.commit()
        rows.append(row[0])
    assert rows == [0, 1, 2]


def test_del_isolation_level_segfault(con: AnyConnection) -> None:
    with pytest.raises(AttributeError):
        del con.isolation_level


def test_bpo37347(con: AnyConnection) -> None:
    class Printer:
        def log(self, *args: object) -> int:
            return sqlite3.SQLITE_OK

    printer = Printer()
    con.set_trace_callback(printer.log)
    con.set_trace_callback(printer.log)
    con.execute("select 1")
    con.set_trace_callback(None)


def test_return_empty_bytestring(con: AnyConnection) -> None:
    assert con.execute("select X''").fetchone()[0] == b""


def test_table_lock_cursor_replace_stmt(con: AnyConnection) -> None:
    cur = con.cursor()
    cur.execute("create table t(t)")
    cur.executemany("insert into t values(?)", ((v,) for v in range(5)))
    con.commit()
    cur.execute("select t from t")
    cur.execute("drop table t")
    con.commit()


def test_table_lock_cursor_dealloc(con: AnyConnection) -> None:
    con.execute("create table t(t)")
    con.executemany("insert into t values(?)", ((v,) for v in range(5)))
    con.commit()
    cur = con.execute("select t from t")
    del cur
    con.execute("drop table t")
    con.commit()
