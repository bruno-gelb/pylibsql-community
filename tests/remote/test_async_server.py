"""The async API against a server, for what the conformance suite (which runs on it too, see tests/blocking.py) can't
see: the event loop keeps running, tasks work side by side, a cancelled task leaves nothing behind."""

import asyncio
import sqlite3
import time
from contextlib import aclosing

import pytest

import pylibsql
from tests.conftest import READ_ONLY_TOKEN

SLOW = "WITH RECURSIVE n (i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 50000000) SELECT count(*) FROM n"


def test_the_readme_example(server_url: str) -> None:
    async def main() -> None:
        async with aclosing(await pylibsql.aconnect(server_url)) as db:
            await db.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT UNIQUE)")
            async with db:
                await db.executemany("INSERT INTO users (name) VALUES (?)", [("ada",), ("grace",)])
            assert not db.in_transaction
            with pytest.raises(sqlite3.IntegrityError, match="UNIQUE constraint failed: users.name"):
                async with db:
                    await db.execute("INSERT INTO users (name) VALUES ('joan')")
                    await db.execute("INSERT INTO users (name) VALUES ('ada')")
            db.row_factory = sqlite3.Row
            names = [row["name"] async for row in await db.execute("SELECT name FROM users ORDER BY id")]
            assert names == ["ada", "grace"]
        with pytest.raises(sqlite3.ProgrammingError, match="closed database"):
            await db.execute("SELECT 1")

    asyncio.run(main())


def test_the_loop_runs_while_a_task_waits_for_the_write_lock(server_url: str) -> None:
    async def main() -> None:
        holder = await pylibsql.aconnect(server_url, autocommit=True)
        waiter = await pylibsql.aconnect(server_url, autocommit=True)
        await holder.execute("CREATE TABLE t (x)")
        await holder.execute("BEGIN IMMEDIATE")
        gaps: list[float] = []

        async def tick() -> None:
            while True:
                last = time.perf_counter()
                await asyncio.sleep(0.01)
                gaps.append(time.perf_counter() - last)

        ticker = asyncio.create_task(tick())
        started = time.perf_counter()
        begun = asyncio.create_task(waiter.execute("BEGIN IMMEDIATE"))
        await asyncio.sleep(0.5)
        assert not begun.done()
        await holder.execute("COMMIT")
        await begun
        assert time.perf_counter() - started >= 0.4
        ticker.cancel()
        assert max(gaps) < 0.2, f"a 10 ms ticker stalled for {max(gaps):.3f} s"
        await waiter.execute("COMMIT")
        await holder.close()
        await waiter.close()

    asyncio.run(main())


def test_tasks_with_connections_of_their_own_all_commit(server_url: str) -> None:
    async def main() -> None:
        async with aclosing(await pylibsql.aconnect(server_url, autocommit=True)) as db:
            await db.execute("CREATE TABLE t (writer, n)")

            async def write(writer: int) -> None:
                async with aclosing(await pylibsql.aconnect(server_url, isolation_level="IMMEDIATE")) as own:
                    for n in range(5):
                        async with own:
                            await own.execute("INSERT INTO t VALUES (?, ?)", (writer, n))

            await asyncio.gather(*map(write, range(5)))
            assert await (await db.execute("SELECT count(*), count(DISTINCT writer) FROM t")).fetchone() == (25, 5)

    asyncio.run(main())


def test_tasks_sharing_a_connection(server_url: str) -> None:
    async def main() -> None:
        async with aclosing(await pylibsql.aconnect(server_url)) as db:
            await db.execute("CREATE TABLE t (x)")
            await asyncio.gather(*(db.execute("INSERT INTO t VALUES (?)", (n,)) for n in range(10)))
            await db.commit()
            assert await (await db.execute("SELECT count(*) FROM t")).fetchone() == (10,)

    asyncio.run(main())


def test_a_cancelled_transaction_gives_up_the_write_lock(server_url: str) -> None:
    """Not after the server's 5 seconds, but at once: cancelling closes the HTTP connection, and the server rolls the
    stream back."""

    async def main() -> None:
        db = await pylibsql.aconnect(server_url, autocommit=True)
        other = await pylibsql.aconnect(server_url, autocommit=True)
        await db.execute("CREATE TABLE t (x)")
        await db.execute("BEGIN IMMEDIATE")
        await db.execute("INSERT INTO t VALUES (1)")
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.3):
                await db.execute(SLOW)
        started = time.perf_counter()
        await other.execute("INSERT INTO t VALUES (2)")
        assert time.perf_counter() - started < 2
        assert await (await db.execute("SELECT x FROM t")).fetchall() == [(2,)]  # db works, its INSERT is gone
        await db.close()
        await other.close()

    asyncio.run(main())


def test_a_connection_outlives_its_loop(server_url: str) -> None:
    """Two asyncio.run() one after the other: the HTTP client is another, the server's stream the same."""
    db = asyncio.run(pylibsql.aconnect(server_url, autocommit=True))

    async def run(sql: str) -> None:
        await db.execute(sql)

    asyncio.run(run("BEGIN"))
    asyncio.run(run("CREATE TABLE t (x)"))
    assert db.in_transaction
    asyncio.run(run("COMMIT"))
    asyncio.run(db.close())


def test_a_read_only_token(auth_server_url: str) -> None:
    async def main() -> None:
        async with aclosing(await pylibsql.aconnect(auth_server_url, auth_token=READ_ONLY_TOKEN)) as db:
            assert await (await db.execute("SELECT 1")).fetchone() == (1,)
        async with aclosing(await pylibsql.aconnect(auth_server_url, auth_token="wrong")) as db:
            with pytest.raises(sqlite3.OperationalError, match="authentication failed"):
                await db.execute("SELECT 1")

    asyncio.run(main())
