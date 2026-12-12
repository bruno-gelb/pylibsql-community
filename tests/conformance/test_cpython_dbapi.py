"""Ported from CPython's Lib/test/test_sqlite3/test_dbapi.py (Python Software Foundation License), to run on every
backend.

Left out: what a server can't do by design (blobs, user functions, authorizers, progress handlers, interrupt,
limits, serialize), what only makes sense for files (opening paths and URIs, multiprocess locking), uninitialised
and re-initialised connections, and what the other conformance files already cover (threads, rows, parameters).
"""

from __future__ import annotations

import datetime
import sqlite3
import sys
from collections.abc import Callable, Iterator

import pytest

import pylibsql
from pylibsql import AnyConnection

type Connect = Callable[..., AnyConnection]


# --- ModuleTests -----------------------------------------------------------------------------------------------------


def test_api_level() -> None:
    assert pylibsql.apilevel == "2.0"


def test_param_style() -> None:
    assert pylibsql.paramstyle == "qmark"


@pytest.mark.parametrize(
    ("name", "base"),
    [
        ("Warning", Exception),
        ("Error", Exception),
        ("InterfaceError", sqlite3.Error),
        ("DatabaseError", sqlite3.Error),
        ("DataError", sqlite3.DatabaseError),
        ("OperationalError", sqlite3.DatabaseError),
        ("IntegrityError", sqlite3.DatabaseError),
        ("InternalError", sqlite3.DatabaseError),
        ("ProgrammingError", sqlite3.DatabaseError),
        ("NotSupportedError", sqlite3.DatabaseError),
    ],
)
def test_exception_hierarchy(name: str, base: type) -> None:
    assert issubclass(getattr(pylibsql, name), base)
    assert getattr(pylibsql, name) is getattr(sqlite3, name)


def test_extended_error_code_on_exception(connect: Connect, backend: str) -> None:
    cx = connect()
    with cx:
        cx.execute("create table t(t integer check(t > 0))")
    with pytest.raises(sqlite3.IntegrityError, match="constraint failed") as caught:
        cx.execute("insert into t values(-1)")
    if backend == "remote":  # the server sends primary result codes only
        assert caught.value.sqlite_errorcode == sqlite3.SQLITE_CONSTRAINT
        assert caught.value.sqlite_errorname == "SQLITE_CONSTRAINT"
    else:
        assert caught.value.sqlite_errorcode == sqlite3.SQLITE_CONSTRAINT_CHECK
        assert caught.value.sqlite_errorname == "SQLITE_CONSTRAINT_CHECK"


def test_complete_statement() -> None:
    assert not pylibsql.complete_statement("select t")
    assert pylibsql.complete_statement("create table t(t);")


# --- ConstructorTests ------------------------------------------------------------------------------------------------


def test_constructors() -> None:
    assert pylibsql.Date(2004, 10, 28) == sqlite3.Date(2004, 10, 28)
    assert pylibsql.Time(12, 39, 35) == sqlite3.Time(12, 39, 35)
    assert pylibsql.Timestamp(2004, 10, 28, 12, 39, 35) == datetime.datetime(2004, 10, 28, 12, 39, 35)
    assert pylibsql.DateFromTicks(42) == sqlite3.DateFromTicks(42)
    assert pylibsql.TimeFromTicks(42) == sqlite3.TimeFromTicks(42)
    assert pylibsql.TimestampFromTicks(42) == sqlite3.TimestampFromTicks(42)
    assert pylibsql.Binary(b"\0'") == memoryview(b"\0'")


# --- ConnectionTests -------------------------------------------------------------------------------------------------


@pytest.fixture
def cx(connect: Connect) -> AnyConnection:
    """CPython's ConnectionTests and CursorTests set up: a connection with sqlite3's defaults and a table."""
    cx = connect()
    cx.execute("create table test(id integer primary key, name text, income number, unique_test text unique)")
    cx.execute("insert into test(name) values (?)", ("foo",))
    return cx


def test_commit_after_no_changes(cx: AnyConnection) -> None:
    cx.commit()
    cx.commit()


def test_rollback_after_no_changes(cx: AnyConnection) -> None:
    cx.rollback()
    cx.rollback()


def test_use_after_close(cx: AnyConnection) -> None:
    sql = "select 1"
    cu = cx.cursor()
    res = cu.execute(sql)
    cx.close()
    for call in (
        res.fetchall,
        lambda: cu.execute(sql),
        lambda: cu.executemany(sql, []),
        lambda: cu.executescript(sql),
        lambda: cx.execute(sql),
        lambda: cx.executemany(sql, []),
        lambda: cx.executescript(sql),
        lambda: cx.create_function("t", 1, lambda x: x),
        cx.cursor,
    ):
        with pytest.raises(sqlite3.ProgrammingError):
            call()
    with pytest.raises(sqlite3.ProgrammingError), cx:
        pass


def test_connection_exceptions(cx: AnyConnection) -> None:
    for name in (
        "Warning",
        "Error",
        "InterfaceError",
        "DatabaseError",
        "DataError",
        "OperationalError",
        "IntegrityError",
        "InternalError",
        "ProgrammingError",
        "NotSupportedError",
    ):
        assert getattr(cx, name) is getattr(sqlite3, name)


def test_in_transaction(connect: Connect) -> None:
    cx = connect()
    cu = cx.cursor()
    assert cx.in_transaction is False
    cu.execute("create table transactiontest(id integer primary key, name text)")
    assert cx.in_transaction is False
    cu.execute("insert into transactiontest(name) values (?)", ("foo",))
    assert cx.in_transaction is True
    cu.execute("select name from transactiontest where name=?", ["foo"])
    cu.fetchone()
    assert cx.in_transaction is True
    cx.commit()
    assert cx.in_transaction is False
    cu.execute("select name from transactiontest where name=?", ["foo"])
    cu.fetchone()
    assert cx.in_transaction is False


def test_in_transaction_ro(cx: AnyConnection) -> None:
    with pytest.raises(AttributeError):
        cx.in_transaction = True  # ty: ignore[invalid-assignment]


def test_drop_unused_refs(cx: AnyConnection) -> None:
    for n in range(100):
        assert cx.execute(f"select {n}").fetchone()[0] == n


def test_connection_init_good_isolation_levels(connect: Connect) -> None:
    for level in ("", "DEFERRED", "IMMEDIATE", "EXCLUSIVE", None):
        cx = connect(isolation_level=level)
        assert cx.isolation_level == level
        cx = connect()
        cx.isolation_level = level  # ty: ignore[invalid-assignment]
        assert cx.isolation_level == level


def test_connection_init_bad_isolation_level(connect: Connect) -> None:
    msg = "isolation_level string must be '', 'DEFERRED', 'IMMEDIATE', or 'EXCLUSIVE'"
    for level in ("BOGUS", " ", "DEFERRE", "IMMEDIAT", "EXCLUSIV", "DEFERREDS", "IMMEDIATEI", "EXCLUSIVEE"):
        with pytest.raises(ValueError, match=msg):
            connect(isolation_level=level)
        cx = connect()
        with pytest.raises(ValueError, match=msg):
            cx.isolation_level = level  # ty: ignore[invalid-assignment]


@pytest.mark.blocking_only("isolation_level is read-only there")
def test_connection_delete_isolation_level(cx: AnyConnection) -> None:
    with pytest.raises(AttributeError, match="cannot delete attribute"):
        del cx.isolation_level


# --- CursorTests -----------------------------------------------------------------------------------------------------


@pytest.fixture
def cu(cx: AnyConnection) -> Iterator[sqlite3.Cursor | pylibsql.Cursor]:
    cu = cx.cursor()
    yield cu
    cu.close()


def test_execute_no_args(cu: sqlite3.Cursor) -> None:
    cu.execute("delete from test")


def test_execute_illegal_sql(cu: sqlite3.Cursor) -> None:
    with pytest.raises(sqlite3.OperationalError):
        cu.execute("select asdf")


@pytest.mark.parametrize(
    "query",
    [
        "select 1; select 2",
        "select 1; // c++ comments are not allowed",
        "select 1; *not a comment",
        "select 1; -*not a comment",
        "select 1; /* */ a",
        "select 1; /**/a",
        "select 1; -",
        "select 1; /",
        "select 1; -\n- select 2",
        "select 1;\n   -- comment\n   select 2\n",
    ],
)
def test_execute_multiple_statements(cu: sqlite3.Cursor, query: str) -> None:
    with pytest.raises(sqlite3.ProgrammingError, match="You can only execute one statement at a time"):
        cu.execute(query)


@pytest.mark.parametrize(
    "query",
    ["select 1; -- foo bar", "select 1; --", "select 1; /*", "\n    select 5+4;\n\n    /*\n    foo\n    */\n    "],
)
def test_execute_with_appended_comments(cu: sqlite3.Cursor, query: str) -> None:
    cu.execute(query)


def test_execute_wrong_sql_arg(cu: sqlite3.Cursor) -> None:
    with pytest.raises(TypeError):
        cu.execute(42)  # ty: ignore[invalid-argument-type]


def test_execute_args(cu: sqlite3.Cursor) -> None:
    cu.execute("insert into test(id) values (?)", (42,))
    cu.execute("insert into test(income) values (?)", (2500.32,))
    cu.execute("insert into test(name) values (?)", ("Hugo",))
    assert cu.execute("select id, income, name from test where id = 42 or income or name = 'Hugo'").fetchall() == [
        (42, None, None),
        (43, 2500.32, None),
        (44, None, "Hugo"),
    ]


def test_execute_arg_string_with_zero_byte(cu: sqlite3.Cursor) -> None:
    cu.execute("insert into test(name) values (?)", ("Hu\x00go",))
    cu.execute("select name from test where id=?", (cu.lastrowid,))
    assert cu.fetchone()[0] == "Hu\x00go"


def test_execute_non_iterable(cu: sqlite3.Cursor) -> None:
    with pytest.raises(sqlite3.ProgrammingError, match="^parameters are of unsupported type$"):
        cu.execute("insert into test(id) values (?)", 42)  # ty: ignore[invalid-argument-type]


def test_execute_wrong_no_of_args(cu: sqlite3.Cursor) -> None:
    with pytest.raises(sqlite3.ProgrammingError):
        cu.execute("insert into test(id) values (?)", (17, "Egon"))
    with pytest.raises(sqlite3.ProgrammingError):
        cu.execute("insert into test(id) values (?)")


def test_execute_param_sequence(cu: sqlite3.Cursor) -> None:
    class L:
        def __len__(self) -> int:
            return 1

        def __getitem__(self, x: int) -> str:
            assert x == 0
            return "foo"

    cu.execute("insert into test(name) values ('foo')")
    cu.execute("select name from test where name=?", L())
    assert cu.fetchone()[0] == "foo"


def test_execute_param_sequence_bad_len(cu: sqlite3.Cursor) -> None:
    class L:
        def __len__(self) -> int:
            raise ZeroDivisionError

        def __getitem__(self, x: int) -> str:
            raise AssertionError

    with pytest.raises(ZeroDivisionError):
        cu.execute("select name from test where name=?", L())


@pytest.mark.parametrize(
    ("query", "params"),
    [
        ("select :a", (1,)),
        ("select :a, ?, ?", (1, 2, 3)),
        ("select ?, :b, ?", (1, 2, 3)),
        ("select ?, ?, :c", (1, 2, 3)),
        ("select :a, :b, ?", (1, 2, 3)),
    ],
)
@pytest.mark.skipif(sys.version_info < (3, 14), reason="deprecated before 3.14: see test_parameters.py")
def test_execute_named_param_and_sequence(cu: sqlite3.Cursor, query: str, params: tuple) -> None:
    with pytest.raises(sqlite3.ProgrammingError, match="Binding.*is a named parameter"):
        cu.execute(query, params)


def test_execute_indexed_nameless_params(cu: sqlite3.Cursor) -> None:
    assert cu.execute("select ?1, ?2", (1, 2)).fetchall() == [(1, 2)]
    assert cu.execute("select ?2, ?1", (1, 2)).fetchall() == [(2, 1)]


def test_execute_dict_mapping_mapping(cu: sqlite3.Cursor) -> None:
    class D(dict):
        def __missing__(self, key: str) -> str:
            return "foo"

    cu.execute("insert into test(name) values ('foo')")
    cu.execute("select name from test where name=:name", D())
    assert cu.fetchone()[0] == "foo"


def test_execute_dict_mapping_errors(cu: sqlite3.Cursor) -> None:
    with pytest.raises(sqlite3.ProgrammingError):
        cu.execute("select name from test where name=:name and id=:id", {"name": "foo"})
    with pytest.raises(sqlite3.ProgrammingError):
        cu.execute("select name from test where name=:name")
    with pytest.raises(sqlite3.ProgrammingError):
        cu.execute("select name from test where name=?", {"name": "foo"})


def test_rowcount_execute(cu: sqlite3.Cursor) -> None:
    cu.execute("delete from test")
    cu.execute("insert into test(name) values ('foo')")
    cu.execute("insert into test(name) values ('foo')")
    cu.execute("update test set name='bar'")
    assert cu.rowcount == 2


def test_rowcount_select(cu: sqlite3.Cursor) -> None:
    cu.execute("select 5 union select 6")
    assert cu.rowcount == -1


def test_rowcount_update_returning(cu: sqlite3.Cursor) -> None:
    cu.execute("update test set name='bar' where name='foo' returning 1")
    assert cu.fetchone()[0] == 1
    assert cu.rowcount == 1


def test_rowcount_prefixed_with_comment(cu: sqlite3.Cursor) -> None:
    cu.execute("\n    -- foo\n    insert into test(name) values ('foo'), ('foo')\n")
    assert cu.rowcount == 2
    cu.execute(
        "\n    /* -- messy *r /* /* ** *- *--\n    */\n    /* one more */ insert into test(name) values ('messy')\n"
    )
    assert cu.rowcount == 1
    cu.execute("/* bar */ update test set name='bar' where name='foo'")
    assert cu.rowcount == 3


def test_rowcount_vaccuum(cx: AnyConnection, cu: sqlite3.Cursor, backend: str) -> None:
    cu.executemany("insert into test(income) values(?)", ((1,), (2,), (3,)))
    assert cu.rowcount == 3
    cx.commit()
    if backend == "remote":  # the server refuses VACUUM
        with pytest.raises(sqlite3.OperationalError, match="unsupported statement"):
            cu.execute("vacuum")
    else:
        cu.execute("vacuum")
        assert cu.rowcount == -1


def test_total_changes(cx: AnyConnection, cu: sqlite3.Cursor) -> None:
    cu.execute("insert into test(name) values ('foo')")
    cu.execute("insert into test(name) values ('foo')")
    assert cx.total_changes > 2


def test_execute_many_sources(cu: sqlite3.Cursor) -> None:
    class MyIter:
        def __init__(self) -> None:
            self.value = 5

        def __iter__(self) -> MyIter:
            return self

        def __next__(self) -> tuple[int]:
            if self.value == 10:
                raise StopIteration
            self.value += 1
            return (self.value,)

    def mygen() -> Iterator[tuple[int]]:
        yield from ((i,) for i in range(5))

    cu.executemany("insert into test(income) values (?)", [(x,) for x in range(100, 110)])
    cu.executemany("insert into test(income) values (?)", MyIter())
    cu.executemany("insert into test(income) values (?)", mygen())
    assert cu.execute("select count(*) from test where income is not null").fetchone() == (20,)


def test_execute_many_errors(cu: sqlite3.Cursor) -> None:
    with pytest.raises(TypeError):
        cu.executemany(42, [(3,)])  # ty: ignore[invalid-argument-type]
    with pytest.raises(sqlite3.ProgrammingError):
        cu.executemany("select ?", [(3,)])
    with pytest.raises(TypeError):
        cu.executemany("insert into test(income) values (?)", 42)  # ty: ignore[invalid-argument-type]


def test_fetch_iter(cu: sqlite3.Cursor) -> None:
    cu.execute("delete from test")
    cu.execute("insert into test(id) values (?)", (5,))
    cu.execute("insert into test(id) values (?)", (6,))
    cu.execute("select id from test order by id")
    assert [row[0] for row in cu] == [5, 6]


def test_fetchone(cx: AnyConnection, cu: sqlite3.Cursor) -> None:
    cu.execute("select name from test")
    assert cu.fetchone()[0] == "foo"
    assert cu.fetchone() is None
    assert cx.cursor().fetchone() is None


def test_array_size(cu: sqlite3.Cursor) -> None:
    assert cu.arraysize == 1
    cu.arraysize = 2
    cu.execute("delete from test")
    cu.execute("insert into test(name) values ('A')")
    cu.execute("insert into test(name) values ('B')")
    cu.execute("insert into test(name) values ('C')")
    cu.execute("select name from test")
    assert len(cu.fetchmany()) == 2


@pytest.fixture
def checks_sizes(backend: str) -> bool:
    """Whether a negative size or a too large `arraysize` is an error and `fetchmany(0)` returns nothing: since Python
    3.13 in sqlite3 (3.12 lets them through, and `fetchmany(0)` returns every row); always on a server."""
    return sys.version_info >= (3, 13) or backend == "remote"


def test_invalid_array_size(cu: sqlite3.Cursor, checks_sizes: bool) -> None:
    uint32_max = (1 << 32) - 1
    cu.arraysize = 2
    with pytest.raises(TypeError):
        cu.arraysize = 1.0  # ty: ignore[invalid-assignment]
    if checks_sizes:
        with pytest.raises(ValueError):
            cu.arraysize = -3
        with pytest.raises(OverflowError):
            cu.arraysize = uint32_max + 1
    # left out: 2**1000, -2**1000 and `del cu.arraysize`, which raise SystemError in CPython 3.14's sqlite3, and
    # that a failed assignment keeps the value (3.14's sqlite3 sets 0)


def test_fetchmany(cu: sqlite3.Cursor, checks_sizes: bool) -> None:
    assert cu.fetchmany() == []
    assert cu.fetchmany(1000) == []
    cu.execute("select name from test")
    assert len(cu.fetchmany()) == 1
    cu.execute("select name from test")
    assert len(cu.fetchmany(100)) == 1
    assert cu.fetchmany(100) == []
    cu.execute("select name from test")
    if checks_sizes:
        assert cu.fetchmany(0) == []
    assert len(cu.fetchmany(100)) == 1
    assert cu.fetchmany(100) == []
    cu.execute("select name from test")
    assert len(cu.fetchmany(size=100)) == 1


def test_invalid_fetchmany(cu: sqlite3.Cursor, checks_sizes: bool) -> None:
    with pytest.raises(TypeError):
        cu.fetchmany(1.0)  # ty: ignore[invalid-argument-type]
    if checks_sizes:
        with pytest.raises(ValueError):
            cu.fetchmany(-3)
    with pytest.raises(OverflowError):
        cu.fetchmany(1 << 32)
    with pytest.raises(TypeError):
        cu.fetchmany(None)


def test_fetchall(cu: sqlite3.Cursor) -> None:
    cu.execute("select name from test")
    assert len(cu.fetchall()) == 1
    assert cu.fetchall() == []


def test_setinputsizes_and_setoutputsize(cu: sqlite3.Cursor) -> None:
    cu.setinputsizes([3, 4, 5])
    cu.setoutputsize(5, 0)
    cu.setoutputsize(42)


def test_cursor_connection(cx: AnyConnection, cu: sqlite3.Cursor) -> None:
    assert cu.connection is cx


def test_wrong_cursor_callable(cx: AnyConnection) -> None:
    def f() -> None:
        pass

    with pytest.raises(TypeError):
        cx.cursor(f)  # ty: ignore[no-matching-overload, invalid-argument-type]


def test_last_row_id_on_replace(cu: sqlite3.Cursor) -> None:
    for statement in ("INSERT OR REPLACE", "REPLACE"):
        cu.execute(f"{statement} INTO test(id, unique_test) VALUES (?, ?)", (1, "foo"))
        assert cu.lastrowid == 1


def test_last_row_id_on_ignore(cu: sqlite3.Cursor) -> None:
    cu.execute("insert or ignore into test(unique_test) values (?)", ("test",))
    assert cu.lastrowid == 2
    cu.execute("insert or ignore into test(unique_test) values (?)", ("test",))
    assert cu.lastrowid == 2


def test_last_row_id_insert_o_r(cu: sqlite3.Cursor) -> None:
    results = []
    for statement in ("FAIL", "ABORT", "ROLLBACK"):
        sql = f"INSERT OR {statement} INTO test(unique_test) VALUES (?)"  # noqa: S608 (constants)
        cu.execute(sql, (statement,))
        results.append((statement, cu.lastrowid))
        with pytest.raises(sqlite3.IntegrityError):
            cu.execute(sql, (statement,))
        results.append((statement, cu.lastrowid))
    assert results == [("FAIL", 2), ("FAIL", 2), ("ABORT", 3), ("ABORT", 3), ("ROLLBACK", 4), ("ROLLBACK", 4)]


def test_column_count(cu: sqlite3.Cursor) -> None:
    select = "select * from test"
    old_count = len(cu.execute(select).description)
    cu.execute("alter table test add newcol")
    assert len(cu.execute(select).description) - old_count == 1


def test_same_query_in_multiple_cursors(cx: AnyConnection) -> None:
    cursors = [cx.execute("select 1") for _ in range(3)]
    for cu in cursors:
        assert cu.fetchall() == [(1,)]


# --- ExtensionTests --------------------------------------------------------------------------------------------------


def test_script_string_sql(connect: Connect) -> None:
    cur = connect().cursor()
    cur.executescript(
        """
        -- bla bla
        /* a stupid comment */
        create table a(i);
        insert into a(i) values (5);
        """
    )
    cur.execute("select i from a")
    assert cur.fetchone()[0] == 5


def test_script_syntax_error(connect: Connect, backend: str) -> None:
    script = "CREATE TABLE test(x);\nasdf;\nCREATE TABLE test2(x)"
    if backend == "remote":  # the server skips a lone word after the first statement of a script, and runs the rest
        connect().executescript(script)
        return
    with pytest.raises(sqlite3.OperationalError):
        connect().executescript(script)


def test_script_error_normal(connect: Connect) -> None:
    with pytest.raises(sqlite3.OperationalError):
        connect().executescript("CREATE TABLE test(sadfsadfdsa);\nSELECT foo FROM hurz;")


def test_cursor_executescript_argument_errors(connect: Connect) -> None:
    cur = connect().cursor()
    with pytest.raises(TypeError):
        cur.executescript(b"CREATE TABLE test(foo);")  # ty: ignore[invalid-argument-type]
    with pytest.raises(ValueError):
        cur.executescript("CREATE TABLE a(i);\0\nINSERT INTO a(i) VALUES (5);")
    with pytest.raises(UnicodeEncodeError):
        cur.executescript("CREATE TABLE a(s);\nINSERT INTO a(s) VALUES ('\ud8ff');")


def test_cursor_executescript_tx_control(connect: Connect) -> None:
    con = connect()
    con.execute("begin")
    assert con.in_transaction
    con.executescript("select 1")
    assert not con.in_transaction


def test_connection_execute_executemany_executescript(connect: Connect) -> None:
    con = connect()
    assert con.execute("select 5").fetchone()[0] == 5
    con.execute("create table test(foo)")
    con.executemany("insert into test(foo) values (?)", [(3,), (4,)])
    assert con.execute("select foo from test order by foo").fetchall() == [(3,), (4,)]
    con.executescript("CREATE TABLE test2(foo);\nINSERT INTO test2(foo) VALUES (5);")
    assert con.execute("select foo from test2").fetchone()[0] == 5


# --- ClosedConTests and ClosedCurTests -------------------------------------------------------------------------------


def test_closed_connection(connect: Connect) -> None:
    con = connect()
    cur = con.cursor()
    con.close()
    for call in (
        con.cursor,
        con.commit,
        con.rollback,
        lambda: cur.execute("select 4"),
        lambda: con.create_function("foo", 1, lambda x: 17),
        lambda: con.set_authorizer(lambda *args: sqlite3.SQLITE_DENY),
        lambda: con.set_progress_handler(lambda: None, 100),
    ):
        with pytest.raises(sqlite3.ProgrammingError, match="Cannot operate on a closed database."):
            call()


def test_closed_cursor(connect: Connect) -> None:
    cur = connect().cursor()
    cur.close()
    calls: dict[str, tuple] = {
        "execute": ("select 4 union select 5",),
        "executescript": ("select 4 union select 5",),
        "executemany": ("insert into foo(bar) values (?)", [(3,), (4,)]),
        "fetchall": (),
        "fetchmany": (),
        "fetchone": (),
    }
    for name, params in calls.items():
        with pytest.raises(sqlite3.ProgrammingError):
            getattr(cur, name)(*params)


# --- SqliteOnConflictTests -------------------------------------------------------------------------------------------


@pytest.fixture
def conflict(connect: Connect) -> AnyConnection:
    cx = connect()
    cx.execute("CREATE TABLE test(id INTEGER PRIMARY KEY, name TEXT, unique_name TEXT UNIQUE)")
    return cx


def test_on_conflict_rollback_with_explicit_transaction(conflict: AnyConnection) -> None:
    conflict.isolation_level = None
    cu = conflict.cursor()
    cu.execute("BEGIN")
    cu.execute("INSERT INTO test(name) VALUES ('abort_test')")
    cu.execute("INSERT OR ROLLBACK INTO test(unique_name) VALUES ('foo')")
    with pytest.raises(sqlite3.IntegrityError):
        cu.execute("INSERT OR ROLLBACK INTO test(unique_name) VALUES ('foo')")
    conflict.commit()
    assert cu.execute("SELECT name, unique_name from test").fetchall() == []


def test_on_conflict_abort_raises_with_explicit_transactions(conflict: AnyConnection) -> None:
    conflict.isolation_level = None
    cu = conflict.cursor()
    cu.execute("BEGIN")
    cu.execute("INSERT INTO test(name) VALUES ('abort_test')")
    cu.execute("INSERT OR ABORT INTO test(unique_name) VALUES ('foo')")
    with pytest.raises(sqlite3.IntegrityError):
        cu.execute("INSERT OR ABORT INTO test(unique_name) VALUES ('foo')")
    conflict.commit()
    assert cu.execute("SELECT name, unique_name FROM test").fetchall() == [("abort_test", None), (None, "foo")]


def test_on_conflict_rollback_without_transaction(conflict: AnyConnection) -> None:
    cu = conflict.cursor()
    cu.execute("INSERT INTO test(name) VALUES ('abort_test')")
    cu.execute("INSERT OR ROLLBACK INTO test(unique_name) VALUES ('foo')")
    with pytest.raises(sqlite3.IntegrityError):
        cu.execute("INSERT OR ROLLBACK INTO test(unique_name) VALUES ('foo')")
    assert cu.execute("SELECT name, unique_name FROM test").fetchall() == []
    assert not conflict.in_transaction


def test_on_conflict_abort_raises_without_transactions(conflict: AnyConnection) -> None:
    cu = conflict.cursor()
    cu.execute("INSERT INTO test(name) VALUES ('abort_test')")
    cu.execute("INSERT OR ABORT INTO test(unique_name) VALUES ('foo')")
    with pytest.raises(sqlite3.IntegrityError):
        cu.execute("INSERT OR ABORT INTO test(unique_name) VALUES ('foo')")
    assert cu.execute("SELECT name, unique_name FROM test").fetchall() == [("abort_test", None), (None, "foo")]


def test_on_conflict_fail(conflict: AnyConnection) -> None:
    cu = conflict.cursor()
    cu.execute("INSERT OR FAIL INTO test(unique_name) VALUES ('foo')")
    with pytest.raises(sqlite3.IntegrityError):
        cu.execute("INSERT OR FAIL INTO test(unique_name) VALUES ('foo')")
    assert cu.fetchall() == []


def test_on_conflict_ignore(conflict: AnyConnection) -> None:
    cu = conflict.cursor()
    cu.execute("INSERT OR IGNORE INTO test(unique_name) VALUES ('foo')")
    cu.execute("INSERT OR IGNORE INTO test(unique_name) VALUES ('foo')")
    assert cu.execute("SELECT unique_name FROM test").fetchall() == [("foo",)]


def test_on_conflict_replace(conflict: AnyConnection) -> None:
    cu = conflict.cursor()
    cu.execute("INSERT OR REPLACE INTO test(name, unique_name) VALUES ('Data!', 'foo')")
    cu.execute("INSERT OR REPLACE INTO test(name, unique_name) VALUES ('Very different data!', 'foo')")
    assert cu.execute("SELECT name, unique_name FROM test").fetchall() == [("Very different data!", "foo")]


# --- RowTests --------------------------------------------------------------------------------------------------------


def test_row_getitem_bad_keys(connect: Connect) -> None:
    cx = connect()
    cx.row_factory = sqlite3.Row
    row = cx.execute("SELECT 1 as a, 2 as b").fetchone()
    assert (row[0], row[1], row["a"], row["b"]) == (1, 2, 1, 2)
    for key in ("nokey", 4, 1.2):
        with pytest.raises(IndexError):
            row[key]


def test_row_is_a_sequence(connect: Connect) -> None:
    from collections.abc import Sequence

    cx = connect()
    cx.row_factory = sqlite3.Row
    assert isinstance(cx.execute("SELECT 1").fetchone(), Sequence)
