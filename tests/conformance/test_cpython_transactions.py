"""Ported from CPython's Lib/test/test_sqlite3/test_transactions.py (Python Software Foundation License), to run on
every backend.

Left out: the test that runs a subprocess at interpreter shutdown, and the checks of invalid `autocommit` values,
which test_transactions.py already covers.
"""

import sqlite3
from collections.abc import Callable, Generator
from contextlib import contextmanager

import pytest

from pylibsql import AnyConnection

type Connect = Callable[..., AnyConnection]


# --- TransactionTests: two connections to one database ---------------------------------------------------------------


@pytest.fixture
def con1(connect: Connect) -> AnyConnection:
    return connect(timeout=0)


@pytest.fixture
def con2(connect: Connect) -> AnyConnection:
    return connect(timeout=0)


def test_dml_does_not_auto_commit_before(con1: AnyConnection, con2: AnyConnection) -> None:
    con1.execute("create table test(i)")
    con1.execute("insert into test(i) values (5)")
    con1.execute("create table test2(j)")
    assert con2.execute("select i from test").fetchall() == []
    con1.rollback()


def test_insert_starts_transaction(con1: AnyConnection, con2: AnyConnection) -> None:
    con1.execute("create table test(i)")
    con1.execute("insert into test(i) values (5)")
    assert con2.execute("select i from test").fetchall() == []
    con1.rollback()


@pytest.mark.parametrize(
    ("statement", "expected"),
    [("update test set i=6", [(5,)]), ("delete from test", [(5,)]), ("replace into test(i) values (6)", [(5,)])],
)
def test_dml_starts_transaction(
    con1: AnyConnection, con2: AnyConnection, statement: str, expected: list[tuple[int]]
) -> None:
    con1.execute("create table test(i)")
    con1.execute("insert into test(i) values (5)")
    con1.commit()
    con1.execute(statement)
    assert con1.in_transaction
    assert con2.execute("select i from test").fetchall() == expected
    con1.rollback()


def test_toggle_auto_commit(con1: AnyConnection, con2: AnyConnection) -> None:
    con1.execute("create table test(i)")
    con1.execute("insert into test(i) values (5)")
    con1.isolation_level = None
    assert con1.isolation_level is None
    assert len(con2.execute("select i from test").fetchall()) == 1

    con1.isolation_level = "DEFERRED"
    assert con1.isolation_level == "DEFERRED"
    con1.execute("insert into test(i) values (5)")
    assert len(con2.execute("select i from test").fetchall()) == 1
    con1.rollback()


def test_raise_timeout_and_locking(con1: AnyConnection, con2: AnyConnection, backend: str) -> None:
    if backend == "remote":
        pytest.skip("timeout= is a local busy wait: the server makes a second writer wait for the lock instead")
    con1.execute("create table test(i)")
    con1.execute("insert into test(i) values (5)")
    with pytest.raises(sqlite3.OperationalError, match="database is locked"):
        con2.execute("insert into test(i) values (5)")
    con1.commit()  # without rolling back con2 first


def test_rollback_cursor_consistency(connect: Connect) -> None:
    con = connect()
    cur = con.cursor()
    cur.execute("create table test(x)")
    cur.execute("insert into test(x) values (5)")
    cur.execute("select 1 union select 2 union select 3")
    con.rollback()
    assert cur.fetchall() == [(1,), (2,), (3,)]


def test_multiple_cursors_and_iternext(con1: AnyConnection, con2: AnyConnection) -> None:
    cursors = {}

    def sql(cx: AnyConnection, sql: str, *args: object) -> sqlite3.Cursor:
        cu = cx.cursor()
        cu.execute(sql, args)
        cursors[id(sql)] = cu
        return cu  # ty: ignore[invalid-explicit-return]

    con1.execute("create table t(t)")
    sql(con1, "insert into t values (?), (?), (?)", "u1", "u2", "u3")
    con1.commit()

    assert sql(con2, "select count(*) from t").fetchone()[0] == 3
    assert sql(con2, "delete from t").rowcount == 3
    con2.commit()

    sql(con1, "insert into t values (?)", "u4")
    sql(con1, "insert into t values (?)", "u5")
    assert sql(con2, "select count(*) from t").fetchone()[0] == 0
    assert sql(con1, "select count(*) from t").fetchone()[0] == 2
    con1.commit()
    assert sql(con2, "select count(*) from t").fetchone()[0] == 2


# --- RollbackTests ---------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("then", ["close_cursor", "new_query"])
def test_no_duplicate_rows_after_rollback(connect: Connect, then: str) -> None:
    con = connect()
    cur1, cur2 = con.cursor(), con.cursor()
    with con:
        con.execute("create table t(c)")
        con.executemany("insert into t values(?)", [(0,), (1,), (2,)])
    cur1.execute("begin transaction")
    cur1.execute("select c from t")
    con.rollback()
    res = cur2.execute("select c from t")
    if then == "close_cursor":
        cur1.close()
    else:
        cur1.execute("select c from t where c = 1")
    assert [row[0] for row in res] == [0, 1, 2]


# --- SpecialCommandTests and TransactionalDDL ------------------------------------------------------------------------


def test_drop_table(connect: Connect) -> None:
    cur = connect().cursor()
    cur.execute("create table test(i)")
    cur.execute("insert into test(i) values (5)")
    cur.execute("drop table test")


def test_pragma(connect: Connect, backend: str) -> None:
    cur = connect().cursor()
    cur.execute("create table test(i)")
    cur.execute("insert into test(i) values (5)")
    if backend == "remote":  # the server takes only a few PRAGMA assignments
        with pytest.raises(sqlite3.OperationalError, match="unsupported statement"):
            cur.execute("pragma count_changes=1")
    else:
        cur.execute("pragma count_changes=1")


def test_ddl_does_not_autostart_transaction(connect: Connect) -> None:
    con = connect()
    con.execute("create table test(i)")
    con.rollback()
    assert con.execute("select * from test").fetchall() == []


@pytest.mark.parametrize("begin", ["begin", "begin immediate"])
def test_transactional_ddl(connect: Connect, begin: str) -> None:
    con = connect()
    con.execute(begin)
    con.execute("create table test(i)")
    con.rollback()
    with pytest.raises(sqlite3.OperationalError):
        con.execute("select * from test")


# --- IsolationLevelFromInit and IsolationLevelPostInit ---------------------------------------------------------------

LEVELS = [
    ("", "BEGIN "),
    ("DEFERRED", "BEGIN DEFERRED"),
    ("IMMEDIATE", "BEGIN IMMEDIATE"),
    ("EXCLUSIVE", "BEGIN EXCLUSIVE"),
]


@pytest.mark.parametrize(("level", "begin"), [*LEVELS, (None, None)])
def test_isolation_level_from_init(connect: Connect, level: str | None, begin: str | None) -> None:
    insert = "insert into t values(1)"
    cx = connect(isolation_level=level)
    cx.execute("create table t(t)")
    traced: list[str] = []
    cx.set_trace_callback(traced.append)
    with cx:
        cx.execute(insert)
    assert traced == ([begin, insert, "COMMIT"] if begin else [insert])


@pytest.mark.parametrize(("level", "begin"), [*LEVELS, (None, None)])
def test_isolation_level_post_init(connect: Connect, level: str | None, begin: str | None) -> None:
    insert = "insert into t values(1)"
    cx = connect()
    cx.execute("create table t(t)")
    traced: list[str] = []
    cx.set_trace_callback(traced.append)
    cx.isolation_level = level  # ty: ignore[invalid-assignment]
    with cx:
        cx.execute(insert)
    assert traced == ([begin, insert, "COMMIT"] if begin else [insert])


def test_isolation_level_default(connect: Connect) -> None:
    insert = "insert into t values(1)"
    cx = connect()
    cx.execute("create table t(t)")
    traced: list[str] = []
    cx.set_trace_callback(traced.append)
    with cx:
        cx.execute(insert)
    assert traced == ["BEGIN ", insert, "COMMIT"]


# --- AutocommitAttribute: PEP 249 autocommit, checked by the statements sqlite3 sends --------------------------------


@contextmanager
def trace(cx: AnyConnection, expected: list[str], *, reset: bool = True) -> Generator[None]:
    traced: list[str] = []
    cx.set_trace_callback(traced.append)
    try:
        yield
    finally:
        assert traced == expected
        if reset:
            cx.set_trace_callback(None)


def test_autocommit_default(connect: Connect) -> None:
    assert connect().autocommit == sqlite3.LEGACY_TRANSACTION_CONTROL


@pytest.mark.parametrize("mode", [True, False, sqlite3.LEGACY_TRANSACTION_CONTROL])
def test_autocommit_setget(connect: Connect, mode: bool | int) -> None:
    assert connect(autocommit=mode).autocommit == mode
    cx = connect()
    cx.autocommit = mode
    assert cx.autocommit == mode


@pytest.mark.blocking_only("autocommit is read-only there")
def test_autocommit_delete(connect: Connect, backend: str) -> None:
    if backend != "remote":
        pytest.skip("`del cx.autocommit` crashes the interpreter with some CPython 3.14 builds of sqlite3")
    cx = connect()
    cx.autocommit = False
    with pytest.raises(AttributeError, match="cannot delete autocommit attribute"):
        del cx.autocommit  # ty: ignore[invalid-assignment]
    assert cx.autocommit is False


def test_autocommit_disabled(connect: Connect) -> None:
    cx = connect(autocommit=False)
    assert cx.in_transaction
    with trace(cx, ["SELECT 1", "COMMIT", "BEGIN", "ROLLBACK", "BEGIN"]):
        cx.execute("SELECT 1")
        cx.commit()
        cx.rollback()


def test_autocommit_disabled_implicit_rollback(connect: Connect) -> None:
    cx = connect(autocommit=False)
    assert cx.in_transaction
    with trace(cx, ["ROLLBACK"], reset=False):
        cx.close()


def test_autocommit_enabled(connect: Connect) -> None:
    cx = connect(autocommit=True)
    assert not cx.in_transaction
    with trace(cx, ["CREATE TABLE t(t)", "INSERT INTO t VALUES(1)"]):
        cx.execute("CREATE TABLE t(t)")
        cx.execute("INSERT INTO t VALUES(1)")
        assert not cx.in_transaction


@pytest.mark.parametrize("op", ["commit", "rollback"])
def test_autocommit_enabled_txn_ctl(connect: Connect, op: str) -> None:
    cx = connect(autocommit=True)
    with trace(cx, []):
        getattr(cx, op)()
        assert not cx.in_transaction


def test_autocommit_disabled_then_enabled(connect: Connect) -> None:
    cx = connect(autocommit=False)
    assert cx.in_transaction
    with trace(cx, ["COMMIT"]):
        cx.autocommit = True
        assert not cx.in_transaction


def test_autocommit_enabled_then_disabled(connect: Connect) -> None:
    cx = connect(autocommit=True)
    assert not cx.in_transaction
    with trace(cx, ["BEGIN"]):
        cx.autocommit = False
        assert cx.in_transaction


def test_autocommit_explicit_then_disabled(connect: Connect) -> None:
    cx = connect(autocommit=True)
    with trace(cx, ["BEGIN DEFERRED"]):
        cx.execute("BEGIN DEFERRED")
        cx.autocommit = False
        assert cx.in_transaction


def test_autocommit_enabled_ctx_mgr(connect: Connect) -> None:
    cx = connect(autocommit=True)
    with trace(cx, []):
        with cx:
            assert not cx.in_transaction
        assert not cx.in_transaction


def test_autocommit_disabled_ctx_mgr(connect: Connect) -> None:
    cx = connect(autocommit=False)
    with trace(cx, ["COMMIT", "BEGIN"]):
        with cx:
            assert cx.in_transaction
        assert cx.in_transaction


def test_autocommit_compat_ctx_mgr(connect: Connect) -> None:
    cx = connect(autocommit=sqlite3.LEGACY_TRANSACTION_CONTROL)
    cx.execute("create table t(t)")
    with trace(cx, ["BEGIN ", "INSERT INTO T VALUES(1)", "COMMIT"]):
        with cx:
            assert not cx.in_transaction
            cx.execute("INSERT INTO T VALUES(1)")
            assert cx.in_transaction
        assert not cx.in_transaction


def test_autocommit_enabled_executescript(connect: Connect) -> None:
    cx = connect(autocommit=True)
    with trace(cx, ["BEGIN", "SELECT 1"]):
        cx.execute("BEGIN")
        cx.executescript("SELECT 1")
        assert cx.in_transaction
    cx.rollback()  # leaves the explicit transaction be: autocommit=True
    cx.execute("ROLLBACK")


def test_autocommit_disabled_executescript(connect: Connect) -> None:
    cx = connect(autocommit=False)
    with trace(cx, ["SELECT 1"]):
        assert cx.in_transaction
        cx.executescript("SELECT 1")
        assert cx.in_transaction


def test_autocommit_compat_executescript(connect: Connect) -> None:
    cx = connect(autocommit=sqlite3.LEGACY_TRANSACTION_CONTROL)
    with trace(cx, ["BEGIN", "COMMIT", "SELECT 1"]):
        assert not cx.in_transaction
        cx.execute("BEGIN")
        cx.executescript("SELECT 1")
        assert not cx.in_transaction
