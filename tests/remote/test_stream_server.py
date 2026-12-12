"""The stream against a real libsql-server: transactions across calls, session replay, real expiry."""

import sqlite3
import time

import httpx
import pytest

import pylibsql
from pylibsql import _errors as errors
from pylibsql import _hrana as hrana
from pylibsql._stream import Stream
from pylibsql._transport import HttpTransport


def execute(sql: str) -> hrana.Json:
    return hrana.execute_request(hrana.stmt(sql))


def rows(result: hrana.StreamResult) -> list[tuple[hrana.Value, ...]]:
    assert not isinstance(result, hrana.Error), result
    return hrana.StmtResult.decode(result["result"]).rows


def test_a_transaction_spans_calls(server_url: str) -> None:
    writer = Stream(HttpTransport(), server_url)
    reader = Stream(HttpTransport(), server_url)
    writer.run([execute("CREATE TABLE t (x)")])

    writer.run([execute("BEGIN IMMEDIATE")])
    assert writer.in_transaction
    writer.run([execute("INSERT INTO t VALUES (1)")])
    assert rows(reader.run([execute("SELECT count(*) FROM t")])[0]) == [(0,)]
    writer.run([execute("COMMIT")])
    assert not writer.in_transaction
    assert rows(reader.run([execute("SELECT count(*) FROM t")])[0]) == [(1,)]
    writer.close()
    reader.close()


def test_a_failed_statement_keeps_the_transaction(server_url: str) -> None:
    stream = Stream(HttpTransport(), server_url)
    stream.run([execute("CREATE TABLE t (x UNIQUE)"), execute("BEGIN"), execute("INSERT INTO t VALUES (1)")])
    (failed,) = stream.run([execute("INSERT INTO t VALUES (1)")])
    assert isinstance(failed, hrana.Error) and failed.code == "SQLITE_CONSTRAINT"
    assert stream.in_transaction
    stream.run([execute("ROLLBACK")])
    assert not stream.in_transaction


def test_foreign_keys_survive_a_new_stream(server_url: str) -> None:
    stream = Stream(HttpTransport(), server_url, idle_limit=0.0)  # every call on a new stream
    assert rows(stream.run([execute("PRAGMA foreign_keys")])[0]) == [(1,)]  # the server's default
    stream.run([execute("PRAGMA foreign_keys = OFF")])
    assert rows(stream.run([execute("PRAGMA foreign_keys")])[0]) == [(0,)]


def test_a_closed_stream_is_gone_on_the_server(server_url: str) -> None:
    transport = HttpTransport()
    stream = Stream(transport, server_url)
    stream.run([execute("SELECT 1")])
    baton = stream._baton
    stream.close()
    with pytest.raises(errors.sqlite3.OperationalError):
        transport.pipeline(server_url, baton, [execute("SELECT 1")])


def test_real_expiry(server_url: str) -> None:
    """Waits out libsql-server's 10 s stream expiry once, for both cases."""
    setup = Stream(HttpTransport(), server_url)
    setup.run([execute("CREATE TABLE t (x)")])
    setup.close()

    idle = Stream(HttpTransport(), server_url, idle_limit=3600.0)  # let the server expire it
    idle.run([execute("PRAGMA foreign_keys = OFF")])
    in_transaction = Stream(HttpTransport(), server_url)
    in_transaction.run([execute("BEGIN IMMEDIATE"), execute("INSERT INTO t VALUES (1)")])

    time.sleep(11.5)

    # outside a transaction: invisible, on a new stream with the session restored
    assert rows(idle.run([execute("PRAGMA foreign_keys")])[0]) == [(0,)]

    # inside one: the transaction is gone, and the caller is told
    with pytest.raises(errors.StreamExpiredError):
        in_transaction.run([execute("COMMIT")])
    assert not in_transaction.in_transaction
    assert rows(in_transaction.run([execute("SELECT count(*) FROM t")])[0]) == [(0,)]


# --- autocommit=False: a transaction is always open, also after the server lost one ----------------------------------


def test_a_timed_out_transaction_is_followed_by_a_new_one(server_url: str) -> None:
    """The server gives the write lock to the next writer after 5 s. Statements after that must not commit by
    themselves: with autocommit=False a transaction is always open."""
    slow = pylibsql.connect(server_url, autocommit=False)
    other = pylibsql.connect(server_url, autocommit=True)
    other.execute("CREATE TABLE t (x)")
    slow.execute("INSERT INTO t VALUES (1)")
    other.execute("INSERT INTO t VALUES (2)")  # waits for the lock, then takes it
    with pytest.raises(sqlite3.OperationalError):
        slow.execute("INSERT INTO t VALUES (3)")
    assert slow.in_transaction
    slow.execute("INSERT INTO t VALUES (4)")
    slow.rollback()
    assert other.execute("SELECT x FROM t").fetchall() == [(2,)]
    slow.close()
    other.close()


def test_a_transaction_lost_with_the_connection_is_followed_by_a_new_one(server_url: str) -> None:
    class Breaking(httpx.HTTPTransport):
        broken = False

        def handle_request(self, request: httpx.Request) -> httpx.Response:
            if self.broken:
                raise httpx.ReadError("cut")
            return super().handle_request(request)

    network = Breaking()
    other = pylibsql.connect(server_url, autocommit=True)
    other.execute("CREATE TABLE t (x)")
    with httpx.Client(transport=network) as client:
        db = pylibsql.connect(server_url, autocommit=False, http_client=client)
        db.execute("SELECT * FROM t")
        network.broken = True
        with pytest.raises(pylibsql.ConnectionLostError):
            db.execute("SELECT * FROM t")
        network.broken = False
        assert db.in_transaction
        db.execute("INSERT INTO t VALUES (1)")
        db.rollback()
        assert other.execute("SELECT * FROM t").fetchall() == []
        db.close()
    other.close()
