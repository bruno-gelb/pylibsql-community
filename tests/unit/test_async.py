"""The async API without a server: `aconnect()`, the async transport, the shared client, cancellation."""

import asyncio
import gc
import json
import sqlite3
import sys
from collections.abc import Awaitable, Callable
from typing import Any

import httpx
import pytest

import pylibsql
from pylibsql import _transport as transport

URL = "https://db.example.com"


class FakeServer:
    """Answers every request of every pipeline with success; the transaction follows BEGIN, COMMIT and ROLLBACK."""

    def __init__(self) -> None:
        self.pipelines: list[list[str]] = []
        self.batons: list[str | None] = []
        self.in_transaction = False
        self.before: Callable[[list[str]], Awaitable[None]] | None = None
        self.overlapped = False
        self._busy = False

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        self.overlapped |= self._busy
        self._busy = True
        try:
            return await self._answer(json.loads(request.content))
        finally:
            self._busy = False

    async def _answer(self, body: dict[str, Any]) -> httpx.Response:
        sql = [r["stmt"]["sql"] if r["type"] == "execute" else r["type"] for r in body["requests"]]
        self.pipelines.append(sql)
        self.batons.append(body["baton"])
        await asyncio.sleep(0)  # let the other tasks run
        if self.before is not None:
            await self.before(sql)
        if body["baton"] is None:
            self.in_transaction = False
        results: list[dict[str, Any]] = []
        for statement in sql:
            if statement == "get_autocommit":
                response = {"type": "get_autocommit", "is_autocommit": not self.in_transaction}
            else:
                word = statement.split()[0]
                self.in_transaction = word == "BEGIN" or (self.in_transaction and word not in ("COMMIT", "ROLLBACK"))
                response = {"type": "execute", "result": {"cols": [], "rows": [], "affected_row_count": 1}}
            results.append({"type": "ok", "response": response})
        baton = f"b{len(self.pipelines)}"
        return httpx.Response(200, json={"baton": baton, "base_url": None, "results": results})


def client(handler: Callable[[httpx.Request], Any]) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


# --- aconnect() ------------------------------------------------------------------------------------------------------


def test_connects_without_network_io() -> None:
    async def refuse(request: httpx.Request) -> httpx.Response:
        raise AssertionError("aconnect() must not talk to the server")

    async def main() -> None:
        connection = await pylibsql.aconnect("libsql://db.example.com", http_client=client(refuse), autocommit=True)
        assert isinstance(connection, pylibsql.AsyncConnection)
        assert connection.autocommit is True
        assert connection.isolation_level == ""
        assert not connection.in_transaction
        await connection.close()
        await connection.close()  # twice is fine, as in sqlite3

    asyncio.run(main())


@pytest.mark.parametrize("database", [":memory:", "app.db", "file:app.db"])
def test_refuses_a_local_database(database: str) -> None:
    with pytest.raises(sqlite3.NotSupportedError, match="takes only a libSQL server URL"):
        asyncio.run(pylibsql.aconnect(database))


def test_what_takes_a_round_trip_is_not_an_attribute() -> None:
    async def main() -> None:
        connection = await pylibsql.aconnect(URL, http_client=client(FakeServer()))
        with pytest.raises(AttributeError):
            connection.autocommit = True  # ty: ignore[invalid-assignment]
        with pytest.raises(AttributeError):
            connection.isolation_level = None  # ty: ignore[invalid-assignment]

    asyncio.run(main())


@pytest.mark.skipif(sys.version_info >= (3, 14), reason="an error since 3.14")
def test_a_deprecation_warning_names_the_line_that_awaits() -> None:
    async def main() -> None:
        connection = await pylibsql.aconnect(URL, http_client=client(FakeServer()))
        await connection.execute("SELECT :a", (1,))

    with pytest.warns(DeprecationWarning, match="is a named parameter") as caught:
        asyncio.run(main())
    assert caught[0].filename == __file__


# --- the transport ---------------------------------------------------------------------------------------------------


def test_sends_the_token_and_the_pipeline() -> None:
    seen: list[httpx.Request] = []
    server = FakeServer()

    async def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return await server(request)

    async def main() -> None:
        connection = await pylibsql.aconnect(URL, auth_token="tok", http_client=client(handler))
        await connection.execute("SELECT 1")

    asyncio.run(main())
    (request,) = seen
    assert str(request.url) == f"{URL}/v3/pipeline"
    assert request.headers["authorization"] == "Bearer tok"


@pytest.mark.parametrize(
    ("error", "message", "attempts"),
    [
        (httpx.ConnectError("refused"), "could not connect to https://db.example.com", 2),
        (httpx.PoolTimeout("full"), "could not connect to https://db.example.com", 2),
        (httpx.ReadTimeout("slow"), "no answer from https://db.example.com in time", 1),
        (httpx.RemoteProtocolError("cut"), "the connection to https://db.example.com broke", 1),
    ],
)
def test_retries_only_what_never_left(
    error: Exception, message: str, attempts: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(transport, "_CONNECT_RETRY_DELAY", 0)
    tried: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        tried.append(request)
        raise error

    async def main() -> None:
        connection = await pylibsql.aconnect(URL, http_client=client(handler))
        with pytest.raises(pylibsql.ConnectionLostError, match=message):
            await connection.execute("SELECT 1")

    asyncio.run(main())
    assert len(tried) == attempts


# --- the shared client -----------------------------------------------------------------------------------------------


def test_one_client_per_loop_closed_with_it() -> None:
    async def main() -> httpx.AsyncClient:
        first, second = await asyncio.gather(transport.shared_async_client(), transport.shared_async_client())
        assert first is second
        assert not first.is_closed
        return first

    one, other = asyncio.run(main()), asyncio.run(main())
    assert one is not other
    assert one.is_closed and other.is_closed
    assert not transport._async_shared


def test_a_loop_closed_without_its_generators_is_forgotten() -> None:
    loop = asyncio.new_event_loop()
    loop.run_until_complete(transport.shared_async_client())
    loop.close()
    assert loop in transport._async_shared

    async def main() -> None:
        await transport.shared_async_client()
        assert loop not in transport._async_shared

    asyncio.run(main())
    gc.collect()


# --- tasks and cancellation ------------------------------------------------------------------------------------------


def test_calls_of_several_tasks_run_whole_one_after_another() -> None:
    """The second INSERT must know that the first one has begun the transaction, not send a BEGIN of its own."""
    server = FakeServer()

    async def main() -> None:
        connection = await pylibsql.aconnect(URL, http_client=client(server))
        await asyncio.gather(*(connection.execute("INSERT INTO t VALUES (?)", (n,)) for n in range(3)))
        await connection.commit()

    asyncio.run(main())
    assert not server.overlapped
    insert = "INSERT INTO t VALUES (?)"
    assert server.pipelines == [
        ["BEGIN ", insert, "get_autocommit"],
        [insert, "get_autocommit"],
        [insert, "get_autocommit"],
        ["COMMIT", "get_autocommit"],
    ]


def test_close_waits_for_the_running_call() -> None:
    server = FakeServer()

    async def main() -> None:
        connection = await pylibsql.aconnect(URL, http_client=client(server))
        running = asyncio.create_task(connection.execute("SELECT 1"))
        await asyncio.sleep(0)
        await connection.close()
        await running
        with pytest.raises(sqlite3.ProgrammingError, match="Cannot operate on a closed database"):
            await connection.execute("SELECT 2")

    asyncio.run(main())
    assert not server.overlapped
    assert server.pipelines == [["SELECT 1", "get_autocommit"], ["close"]]


def hang_on(server: FakeServer, word: str) -> None:
    async def before(sql: list[str]) -> None:
        if any(word in statement for statement in sql):
            await asyncio.sleep(60)

    server.before = before


def test_a_cancelled_call_drops_the_stream() -> None:
    server = FakeServer()
    hang_on(server, "slow")

    async def main() -> None:
        connection = await pylibsql.aconnect(URL, http_client=client(server), autocommit=True)
        await connection.execute("BEGIN IMMEDIATE")
        assert connection.in_transaction
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.01):
                await connection.execute("SELECT slow()")
        assert not connection.in_transaction
        await connection.execute("SELECT 1")  # and the connection still works, on a new stream
        assert server.batons == [None, "b1", None]

    asyncio.run(main())


def test_a_call_cancelled_while_it_waits_its_turn_changes_nothing() -> None:
    server = FakeServer()

    async def main() -> None:
        connection = await pylibsql.aconnect(URL, http_client=client(server), autocommit=True)
        await connection.execute("BEGIN")
        running = asyncio.create_task(connection.execute("SELECT 1"))
        waiting = asyncio.create_task(connection.execute("SELECT 2"))
        await asyncio.sleep(0)
        waiting.cancel()
        await running
        with pytest.raises(asyncio.CancelledError):
            await waiting
        assert connection.in_transaction

    asyncio.run(main())
    assert not any("SELECT 2" in sql for sql in server.pipelines)


def test_the_next_transaction_opens_after_a_cancelled_call() -> None:
    """autocommit=False: what follows must not run, and commit, outside a transaction."""
    server = FakeServer()
    hang_on(server, "slow")

    async def main() -> None:
        connection = await pylibsql.aconnect(URL, http_client=client(server), autocommit=False)
        await connection.execute("INSERT INTO t VALUES (1)")
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.01):
                await connection.execute("SELECT slow()")
        assert connection.in_transaction
        await connection.execute("INSERT INTO t VALUES (2)")
        assert server.pipelines[-1] == ["BEGIN", "INSERT INTO t VALUES (2)", "get_autocommit"]

    asyncio.run(main())


def test_the_cursor_is_usable_after_a_cancelled_call() -> None:
    server = FakeServer()
    hang_on(server, "slow")

    async def main() -> None:
        cursor = (await pylibsql.aconnect(URL, http_client=client(server))).cursor()
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.01):
                await cursor.execute("SELECT slow()")
        await cursor.execute("SELECT 1")

    asyncio.run(main())


def test_only_the_thread_that_opened_it() -> None:
    async def main() -> None:
        connection = await pylibsql.aconnect(URL, http_client=client(FakeServer()))

        def elsewhere() -> None:
            asyncio.run(connection.commit())

        with pytest.raises(sqlite3.ProgrammingError, match="can only be used in that same thread"):
            await asyncio.to_thread(elsewhere)

    asyncio.run(main())
