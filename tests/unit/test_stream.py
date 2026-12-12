"""The stream's bookkeeping against a scripted transport: batons, transactions, expiry, session replay."""

import sqlite3
import threading
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field

import pytest

from pylibsql import _errors as errors
from pylibsql import _hrana as hrana
from pylibsql._stream import Stream, session_pragma

URL = "https://db.example.com"
OK: hrana.Json = {"type": "execute", "result": {"cols": [], "rows": [], "affected_row_count": 0}}


def autocommit(value: bool) -> hrana.Json:
    return {"type": "get_autocommit", "is_autocommit": value}


@dataclass
class Call:
    url: str
    baton: str | None
    requests: list[hrana.Json]

    @property
    def sql(self) -> list[str]:
        return [r["stmt"]["sql"] for r in self.requests if r["type"] == "execute"]


type Reply = hrana.PipelineResponse | Exception | Callable[[Call], hrana.PipelineResponse]


@dataclass
class FakeTransport:
    """Answers each pipeline with the next scripted reply; by default every request succeeds, the stream stays open
    and the autocommit state follows BEGIN/COMMIT/ROLLBACK."""

    replies: list[Reply] = field(default_factory=list)
    calls: list[Call] = field(default_factory=list)
    batons: int = 0
    open_transaction: bool = False

    def pipeline(self, url: str, baton: str | None, requests: Sequence[hrana.Json]) -> hrana.PipelineResponse:
        call = Call(url, baton, list(requests))
        self.calls.append(call)
        if self.replies:
            reply = self.replies.pop(0)
            if isinstance(reply, Exception):
                raise reply
            if isinstance(reply, hrana.PipelineResponse):
                return reply
            return reply(call)
        return self.default(call)

    def default(self, call: Call) -> hrana.PipelineResponse:
        results: list[hrana.StreamResult] = []
        for request in call.requests:
            if request["type"] == "get_autocommit":
                results.append(autocommit(not self.open_transaction))
                continue
            sql = request.get("stmt", {}).get("sql", "").upper()
            if sql.startswith("BEGIN"):
                self.open_transaction = True
            elif sql.startswith(("COMMIT", "ROLLBACK", "END")):
                self.open_transaction = False
            results.append(OK)
        self.batons += 1
        return hrana.PipelineResponse(f"b{self.batons}", None, results)

    def close(self) -> None:
        pass


def execute(sql: str) -> hrana.Json:
    return hrana.execute_request(hrana.stmt(sql))


def expired() -> errors.StreamExpiredError:
    return errors.StreamExpiredError("The stream has expired due to inactivity")


def test_first_call_opens_a_stream_and_later_calls_reuse_it() -> None:
    transport = FakeTransport()
    stream = Stream(transport, URL)

    assert stream.run([execute("SELECT 1")]) == [OK]
    stream.run([execute("SELECT 2")])

    first, second = transport.calls
    assert first.baton is None
    assert second.baton == "b1"
    assert first.requests[-1] == hrana.get_autocommit_request()
    assert first.sql == ["SELECT 1"]


def test_tracks_the_transaction_through_get_autocommit() -> None:
    stream = Stream(FakeTransport(), URL)
    assert not stream.in_transaction
    stream.run([execute("BEGIN IMMEDIATE")])
    assert stream.in_transaction
    stream.run([execute("INSERT INTO t VALUES (1)")])
    assert stream.in_transaction
    stream.run([execute("COMMIT")])
    assert not stream.in_transaction


def test_server_closing_the_stream_ends_the_transaction() -> None:
    transport = FakeTransport(replies=[hrana.PipelineResponse(None, None, [OK, autocommit(False)])])
    stream = Stream(transport, URL)
    stream.run([execute("BEGIN")])
    assert not stream.in_transaction
    stream.run([execute("SELECT 1")])
    assert transport.calls[-1].baton is None


def test_follows_base_url_within_the_host_and_resets_with_the_stream() -> None:
    moved = hrana.PipelineResponse("b1", f"{URL}/node/2", [OK, autocommit(True)])
    transport = FakeTransport(replies=[moved])
    stream = Stream(transport, URL)
    stream.run([execute("SELECT 1")])
    stream.run([execute("SELECT 2")])
    assert transport.calls[1].url == f"{URL}/node/2"

    transport.replies = [errors.ConnectionLostError("broke")]
    with pytest.raises(errors.ConnectionLostError):
        stream.run([execute("SELECT 3")])
    stream.run([execute("SELECT 4")])
    assert transport.calls[-1].url == URL
    assert transport.calls[-1].baton is None


def test_expired_outside_a_transaction_retries_on_a_new_stream() -> None:
    transport = FakeTransport()
    stream = Stream(transport, URL)
    stream.run([execute("SELECT 1")])
    transport.replies = [expired()]

    assert stream.run([execute("SELECT 2")]) == [OK]

    _, failed, retried = transport.calls
    assert failed.baton == "b1"
    assert retried.baton is None
    assert retried.sql == ["SELECT 2"]


def test_expired_inside_a_transaction_raises_and_ends_it() -> None:
    transport = FakeTransport()
    stream = Stream(transport, URL)
    stream.run([execute("BEGIN IMMEDIATE")])
    transport.replies = [expired()]

    with pytest.raises(errors.StreamExpiredError):
        stream.run([execute("INSERT INTO t VALUES (1)")])

    assert not stream.in_transaction
    assert len(transport.calls) == 2  # not retried: the transaction is gone
    stream.run([execute("SELECT 1")])
    assert transport.calls[-1].baton is None


def test_expired_on_a_brand_new_stream_is_not_retried_forever() -> None:
    transport = FakeTransport(replies=[expired()])
    stream = Stream(transport, URL)
    with pytest.raises(errors.StreamExpiredError):
        stream.run([execute("SELECT 1")])
    assert len(transport.calls) == 1


def test_a_failed_retry_drops_the_stream() -> None:
    transport = FakeTransport()
    stream = Stream(transport, URL)
    stream.run([execute("SELECT 1")])
    transport.replies = [expired(), errors.ConnectionLostError("broke")]
    with pytest.raises(errors.ConnectionLostError):
        stream.run([execute("SELECT 2")])
    stream.run([execute("SELECT 3")])
    assert transport.calls[-1].baton is None


def test_connection_lost_drops_the_stream_and_the_transaction() -> None:
    transport = FakeTransport()
    stream = Stream(transport, URL)
    stream.run([execute("BEGIN")])
    transport.replies = [errors.ConnectionLostError("broke")]
    with pytest.raises(errors.ConnectionLostError):
        stream.run([execute("COMMIT")])
    assert not stream.in_transaction


def test_an_idle_stream_is_replaced_without_a_round_trip() -> None:
    transport = FakeTransport()
    stream = Stream(transport, URL, idle_limit=0.01)
    stream.run([execute("SELECT 1")])
    time.sleep(0.02)
    stream.run([execute("SELECT 2")])
    assert [call.baton for call in transport.calls] == [None, None]


def test_an_idle_transaction_keeps_its_stream() -> None:
    transport = FakeTransport()
    stream = Stream(transport, URL, idle_limit=0.01)
    stream.run([execute("BEGIN")])
    time.sleep(0.02)
    stream.run([execute("COMMIT")])
    assert transport.calls[-1].baton == "b1"


def test_session_pragmas_are_replayed_on_a_new_stream() -> None:
    transport = FakeTransport()
    stream = Stream(transport, URL)
    stream.run([execute("PRAGMA foreign_keys = OFF")])
    stream.run([execute("pragma Foreign_Keys=ON;")])
    stream.run([execute("PRAGMA user_version = 3")])  # stored in the database: nothing to replay
    transport.replies = [expired()]

    stream.run([execute("SELECT 1")])

    retried = transport.calls[-1]
    assert retried.sql == ["PRAGMA foreign_keys = ON", "SELECT 1"]
    assert retried.requests[0]["stmt"]["want_rows"] is False


def test_replayed_results_are_not_returned() -> None:
    transport = FakeTransport()
    stream = Stream(transport, URL, idle_limit=0.0)
    stream.run([execute("PRAGMA foreign_keys = OFF")])
    results = stream.run([execute("SELECT 1"), execute("SELECT 2")])
    assert len(results) == 2
    assert transport.calls[-1].sql == ["PRAGMA foreign_keys = OFF", "SELECT 1", "SELECT 2"]


def test_failed_or_in_transaction_pragmas_are_not_remembered() -> None:
    def refuse(call: Call) -> hrana.PipelineResponse:
        return hrana.PipelineResponse("b9", None, [hrana.Error("no", "SQL_PARSE_ERROR"), autocommit(True)])

    transport = FakeTransport(replies=[refuse])
    stream = Stream(transport, URL)
    stream.run([execute("PRAGMA foreign_keys = OFF")])
    stream.run([execute("BEGIN")])
    stream.run([execute("PRAGMA foreign_keys = OFF")])
    stream.run([execute("COMMIT")])
    transport.replies = [expired()]
    stream.run([execute("SELECT 1")])
    assert transport.calls[-1].sql == ["SELECT 1"]


def test_remember_adds_a_session_setting() -> None:
    transport = FakeTransport()
    stream = Stream(transport, URL, idle_limit=0.0)
    stream.remember("foreign_keys", "PRAGMA foreign_keys = OFF")
    stream.run([execute("SELECT 1")])
    assert transport.calls[-1].sql == ["PRAGMA foreign_keys = OFF", "SELECT 1"]


def test_a_failed_replay_raises() -> None:
    transport = FakeTransport()
    stream = Stream(transport, URL, idle_limit=0.0)
    stream.remember("foreign_keys", "PRAGMA foreign_keys = OFF")
    transport.replies = [
        hrana.PipelineResponse("b1", None, [hrana.Error("nope", "SQL_PARSE_ERROR"), OK, autocommit(True)])
    ]
    with pytest.raises(sqlite3.OperationalError, match="could not restore a session setting"):
        stream.run([execute("SELECT 1")])


def test_a_short_answer_is_an_interface_error() -> None:
    transport = FakeTransport(replies=[hrana.PipelineResponse("b1", None, [autocommit(True)])])
    with pytest.raises(sqlite3.InterfaceError, match="answered 1 results to 2 requests"):
        Stream(transport, URL).run([execute("SELECT 1")])


def test_close_closes_the_stream_on_the_server() -> None:
    transport = FakeTransport()
    stream = Stream(transport, URL)
    stream.run([execute("SELECT 1")])
    stream.close()
    stream.close()
    assert transport.calls[-1].requests == [hrana.close_request()]
    assert transport.calls[-1].baton == "b1"
    assert len(transport.calls) == 2
    with pytest.raises(sqlite3.ProgrammingError, match="closed database"):
        stream.run([execute("SELECT 1")])


def test_close_without_a_stream_sends_nothing_and_ignores_errors() -> None:
    transport = FakeTransport()
    Stream(transport, URL).close()
    assert transport.calls == []

    stream = Stream(transport, URL)
    stream.run([execute("SELECT 1")])
    transport.replies = [errors.ConnectionLostError("gone")]
    stream.close()
    assert stream.closed


def test_calls_from_many_threads_never_overlap() -> None:
    active = 0
    overlaps = 0
    guard = threading.Lock()

    def slow(call: Call) -> hrana.PipelineResponse:
        nonlocal active, overlaps
        with guard:
            active += 1
            overlaps += active > 1
        time.sleep(0.005)
        with guard:
            active -= 1
        return transport.default(call)

    transport = FakeTransport(replies=[slow] * 40)
    stream = Stream(transport, URL)
    threads = [threading.Thread(target=lambda: [stream.run([execute("SELECT 1")]) for _ in range(5)]) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert overlaps == 0
    batons = [call.baton for call in transport.calls]
    assert len(set(batons)) == len(batons)  # every request used the baton of the one before


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("PRAGMA foreign_keys = ON", ("foreign_keys", "PRAGMA foreign_keys = ON")),
        ("pragma FOREIGN_KEYS=off;", ("foreign_keys", "PRAGMA foreign_keys = off")),
        ("  PRAGMA main.foreign_keys = 1 ; ", ("foreign_keys", "PRAGMA foreign_keys = 1")),
        ("PRAGMA foreign_keys(0)", ("foreign_keys", "PRAGMA foreign_keys = 0")),
        ("PRAGMA query_only = true", ("query_only", "PRAGMA query_only = true")),
        ("PRAGMA foreign_keys", None),
        ("PRAGMA user_version = 3", None),
        ("PRAGMA journal_mode = WAL", None),
        ("PRAGMA table_info(t)", None),
        ("SELECT 'PRAGMA foreign_keys = ON'", None),
        ("PRAGMA foreign_keys = ON; DROP TABLE t", None),
    ],
)
def test_session_pragma(sql: str, expected: tuple[str, str] | None) -> None:
    assert session_pragma(sql) == expected


def test_an_interrupted_call_drops_the_stream() -> None:
    """Ctrl+C while waiting: the answer with the next baton never came, and the last one is used up."""

    def interrupt(call: Call) -> hrana.PipelineResponse:
        raise KeyboardInterrupt

    transport = FakeTransport()
    stream = Stream(transport, URL)
    stream.run([execute("BEGIN")])
    transport.replies = [interrupt]
    with pytest.raises(KeyboardInterrupt):
        stream.run([execute("SELECT 1")])
    assert not stream.in_transaction
    stream.run([execute("SELECT 2")])
    assert transport.calls[-1].baton is None
