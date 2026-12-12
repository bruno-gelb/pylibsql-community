"""check_same_thread behaves like sqlite3's: by default a connection, and its cursors, refuse to be used from a thread
other than the one that opened it; a few attributes are readable from anywhere."""

import sqlite3
import threading
from collections.abc import Callable

import pytest

from pylibsql import AnyConnection

type Connect = Callable[..., AnyConnection]

MESSAGE = (
    r"^SQLite objects created in a thread can only be used in that same thread. The object was created in thread id "
    r"\d+ and this is thread id \d+.$"
)


def in_another_thread(action: Callable[[], object]) -> BaseException | None:
    """Run `action` in a new thread; what it raised, if anything."""
    raised: list[BaseException] = []

    def run() -> None:
        try:
            action()
        except BaseException as e:  # noqa: BLE001 (handed back to the test)
            raised.append(e)

    thread = threading.Thread(target=run)
    thread.start()
    thread.join()
    return raised[0] if raised else None


@pytest.fixture
def connection(connect: Connect) -> AnyConnection:
    connection = connect(autocommit=True)
    connection.execute("CREATE TABLE t (x)")
    return connection


def refused(connection: AnyConnection) -> dict[str, Callable[[], object]]:
    cursor = connection.execute("SELECT 1 UNION ALL SELECT 2")
    return {
        "execute": lambda: connection.execute("SELECT 1"),
        "executemany": lambda: connection.executemany("INSERT INTO t VALUES (?)", []),
        "executescript": lambda: connection.executescript(""),
        "cursor": connection.cursor,
        "commit": connection.commit,
        "rollback": connection.rollback,
        "close": connection.close,
        "autocommit": lambda: connection.autocommit,
        "set autocommit": lambda: setattr(connection, "autocommit", True),
        "set isolation_level": lambda: setattr(connection, "isolation_level", None),
        "__exit__": lambda: connection.__exit__(None, None, None),
        "cursor.execute": lambda: cursor.execute("SELECT 1"),
        "cursor.executemany": lambda: cursor.executemany("INSERT INTO t VALUES (?)", []),
        "cursor.fetchone": cursor.fetchone,
        "cursor.fetchmany": cursor.fetchmany,
        "cursor.fetchall": cursor.fetchall,
        "next(cursor)": lambda: next(cursor),
        "cursor.close": cursor.close,
    }


def allowed(connection: AnyConnection) -> dict[str, Callable[[], object]]:
    cursor = connection.execute("SELECT 1")
    return {
        "in_transaction": lambda: connection.in_transaction,
        "isolation_level": lambda: connection.isolation_level,
        "set row_factory": lambda: setattr(connection, "row_factory", None),
        "set text_factory": lambda: setattr(connection, "text_factory", str),
        "__enter__": connection.__enter__,
        "cursor.description": lambda: cursor.description,
        "cursor.rowcount": lambda: cursor.rowcount,
        "cursor.lastrowid": lambda: cursor.lastrowid,
    }


def test_another_thread_is_refused(connection: AnyConnection) -> None:
    for name, action in refused(connection).items():
        raised = in_another_thread(action)
        assert isinstance(raised, sqlite3.ProgrammingError), name
        assert raised.args[0].count("thread id") == 2, name
    assert connection.execute("SELECT 1").fetchone() == (1,)  # still fine in its own thread


def test_message(connection: AnyConnection) -> None:
    raised = in_another_thread(lambda: connection.execute("SELECT 1"))
    with pytest.raises(sqlite3.ProgrammingError, match=MESSAGE):
        raise raised  # ty: ignore[invalid-raise]


def test_some_attributes_are_readable_from_anywhere(connection: AnyConnection) -> None:
    for name, action in allowed(connection).items():
        assert in_another_thread(action) is None, name


def test_thread_is_checked_before_closed(connection: AnyConnection) -> None:
    connection.close()
    raised = in_another_thread(lambda: connection.execute("SELECT 1"))
    assert isinstance(raised, sqlite3.ProgrammingError)
    assert "thread" in str(raised)


@pytest.mark.blocking_only("no check_same_thread=False there")
def test_check_same_thread_false(connect: Connect) -> None:
    connection = connect(autocommit=True, check_same_thread=False)
    connection.execute("CREATE TABLE t (x)")
    for action in (
        lambda: connection.execute("INSERT INTO t VALUES (1)"),
        lambda: connection.executemany("INSERT INTO t VALUES (?)", [(2,)]),
        lambda: connection.autocommit,
    ):
        assert in_another_thread(action) is None
    cursor = connection.execute("SELECT count(*) FROM t")
    assert in_another_thread(cursor.fetchall) is None
    assert in_another_thread(connection.close) is None


@pytest.mark.blocking_only("no check_same_thread=False there")
def test_connection_opened_in_one_thread_used_in_another(connect: Connect) -> None:
    """The pattern of a threaded web server: a connection opened in one worker thread and used in another."""
    opened: list[AnyConnection] = []
    assert in_another_thread(lambda: opened.append(connect(autocommit=True, check_same_thread=False))) is None
    (connection,) = opened
    assert connection.execute("SELECT 1").fetchone() == (1,)
