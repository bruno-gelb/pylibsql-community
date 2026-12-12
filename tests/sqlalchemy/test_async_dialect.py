"""The async SQLAlchemy dialect: `sqlite+aiolibsql://` URLs, the async engine, AsyncSession and SQLModel."""

from __future__ import annotations

import asyncio
import gc
import sqlite3
import sys
import time
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import aiosqlite
import pytest
from sqlalchemy import ForeignKey, String, event, exc, func, inspect, literal, make_url, pool, select, text
from sqlalchemy.dialects import sqlite
from sqlalchemy.ext.asyncio import AsyncAttrs, AsyncEngine, AsyncSession, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship, selectinload
from sqlmodel import Field, SQLModel
from sqlmodel import select as sqlmodel_select
from sqlmodel.ext.asyncio.session import AsyncSession as SQLModelSession

import pylibsql
from pylibsql.sqlalchemy import AsyncAdapt_libsql_connection, SQLiteDialect_aiolibsql
from tests.conftest import READ_ONLY_TOKEN, READ_WRITE_TOKEN

SLOW = "WITH RECURSIVE n (i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 50000000) SELECT count(*) FROM n"


class Base(AsyncAttrs, DeclarativeBase):
    pass


class Author(Base):
    __tablename__ = "authors"
    id: Mapped[int] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(String(50), unique=True)
    books: Mapped[list[Book]] = relationship(back_populates="author", cascade="all, delete-orphan")


class Book(Base):
    __tablename__ = "books"
    id: Mapped[int] = mapped_column(primary_key=True)
    title: Mapped[str]
    author_id: Mapped[int] = mapped_column(ForeignKey("authors.id"))
    author: Mapped[Author] = relationship(back_populates="books")


class Hero(SQLModel, table=True):
    id: int | None = Field(default=None, primary_key=True)
    name: str = Field(index=True)


authors = Base.metadata.tables["authors"]


@asynccontextmanager
async def opened(url: str, **options: Any) -> AsyncGenerator[AsyncEngine]:
    """An engine on a database with the tables above."""
    engine = create_async_engine(url, **options)
    try:
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
        yield engine
    finally:
        await engine.dispose()


@pytest.fixture(params=["server", "file"])
def url(request: pytest.FixtureRequest, tmp_path: Path) -> str:
    """The same URL scheme for both: an app changes nothing else."""
    if request.param == "file":
        return f"sqlite+aiolibsql:///{tmp_path}/app.db"
    return remote(request.getfixturevalue("server_url"))


def remote(server_url: str, query: str = "") -> str:
    return f"sqlite+aiolibsql://{server_url.removeprefix('http://')}/{query}"


def on_engine(url: str, test: Callable[[AsyncEngine], Awaitable[None]], **options: Any) -> None:
    async def main() -> None:
        async with opened(url, **options) as engine:
            await test(engine)

    asyncio.run(main())


# --- the URL and the registration ------------------------------------------------------------------------------------


def test_the_entry_point_finds_the_dialect() -> None:
    engine = create_async_engine("sqlite+aiolibsql://127.0.0.1:1")
    assert isinstance(engine.dialect, SQLiteDialect_aiolibsql)
    assert engine.dialect.is_async


def test_the_url_means_what_it_means_to_the_sync_dialect() -> None:
    url = make_url("sqlite+aiolibsql://db.example.com/?secure=true&authToken=t0k&mode=ro")
    args, _ = SQLiteDialect_aiolibsql().create_connect_args(url)
    assert args == ["https://db.example.com?authToken=t0k&mode=ro"]


def test_pool_classes() -> None:
    def pool_class(url: str) -> type[pool.Pool]:
        return SQLiteDialect_aiolibsql.get_pool_class(make_url(url))

    assert pool_class("sqlite+aiolibsql://h") is pool.AsyncAdaptedQueuePool
    assert pool_class("sqlite+aiolibsql:///app.db") is pool.AsyncAdaptedQueuePool
    assert pool_class("sqlite+aiolibsql://") is pool.StaticPool


def test_a_local_database_without_aiosqlite_says_what_to_install(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "aiosqlite", None)

    async def main() -> None:
        with pytest.raises(exc.InvalidRequestError, match="pip install aiosqlite"):
            await create_async_engine("sqlite+aiolibsql://").connect()
        assert create_async_engine("sqlite+aiolibsql://127.0.0.1:1").dialect.has_terminate  # a server needs none

    asyncio.run(main())


# --- the same on a server and on a file ------------------------------------------------------------------------------


def test_the_driver_connection(url: str) -> None:
    async def test(engine: AsyncEngine) -> None:
        async with engine.connect() as connection:
            driver = (await connection.get_raw_connection()).driver_connection
            assert isinstance(driver, aiosqlite.Connection if ":///" in url else pylibsql.AsyncConnection)
            version = (await connection.execute(text("SELECT sqlite_version()"))).scalar_one()
        assert engine.dialect.server_version_info == tuple(map(int, version.split(".")))

    on_engine(url, test)


def test_session_commits_rolls_back_and_loads(url: str) -> None:
    async def test(engine: AsyncEngine) -> None:
        async with AsyncSession(engine) as session:
            session.add(Author(name="ada", books=[Book(title="notes"), Book(title="sketch")]))
            await session.commit()
        async with AsyncSession(engine) as session:
            session.add(Author(name="grace"))
            await session.flush()
            await session.rollback()
        async with AsyncSession(engine) as session:
            eager = (await session.scalars(select(Author).options(selectinload(Author.books)))).one()
            assert (eager.name, sorted(book.title for book in eager.books)) == ("ada", ["notes", "sketch"])
        async with AsyncSession(engine) as session:
            lazy = (await session.scalars(select(Author))).one()
            assert len(await lazy.awaitable_attrs.books) == 2
            assert await session.run_sync(lambda blocking: blocking.scalar(select(func.count(Book.id)))) == 2

    on_engine(url, test)


def test_unique_violation_is_an_integrity_error(url: str) -> None:
    async def test(engine: AsyncEngine) -> None:
        async with AsyncSession(engine) as session:
            session.add_all([Author(name="ada"), Author(name="ada")])
            with pytest.raises(exc.IntegrityError) as raised:
                await session.commit()
            assert isinstance(raised.value.orig, sqlite3.IntegrityError)

    on_engine(url, test)


def test_upsert_and_returning(url: str) -> None:
    async def test(engine: AsyncEngine) -> None:
        upsert = sqlite.insert(authors).values(id=1, name="lovelace")
        upsert = upsert.on_conflict_do_update(index_elements=[authors.c.id], set_={"name": upsert.excluded.name})
        async with AsyncSession(engine) as session:
            await session.execute(sqlite.insert(authors).values(id=1, name="ada"))
            assert (await session.execute(upsert.returning(authors.c.name))).scalar_one() == "lovelace"
            await session.commit()

    on_engine(url, test)


def test_executemany_and_streaming(url: str) -> None:
    async def test(engine: AsyncEngine) -> None:
        async with engine.begin() as connection:
            inserted = await connection.execute(authors.insert(), [{"name": f"author {n}"} for n in range(10)])
            assert inserted.rowcount == 10
        async with engine.connect() as connection:
            names = select(authors.c.name).order_by(authors.c.id)
            async with connection.stream(names) as result:
                assert await result.fetchmany(3) == [("author 0",), ("author 1",), ("author 2",)]
                assert await result.fetchone() == ("author 3",)
                assert len([row async for row in result]) == 6

    on_engine(url, test)


def test_connect_listeners_and_foreign_keys(url: str) -> None:
    async def main() -> None:
        engine = create_async_engine(url)
        async with engine.connect() as connection:
            assert (await connection.execute(text("PRAGMA foreign_keys"))).scalar() == 0  # off, as in SQLite
        await engine.dispose()

        @event.listens_for(engine.sync_engine, "connect")
        def foreign_keys_on(dbapi_connection: Any, record: object) -> None:
            cursor = dbapi_connection.cursor()
            cursor.execute("PRAGMA foreign_keys = ON")
            cursor.close()

        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
            with pytest.raises(exc.IntegrityError):
                await connection.execute(Base.metadata.tables["books"].insert().values(title="x", author_id=42))
        await engine.dispose()

    asyncio.run(main())


def test_regexp_and_floor(url: str) -> None:
    async def test(engine: AsyncEngine) -> None:
        async with engine.connect() as connection:
            assert await connection.scalar(select(func.floor(2.5))) == 2
            assert await connection.scalar(select(literal("abc").regexp_match("b"))) == 1

    on_engine(url, test)


def test_autocommit(url: str) -> None:
    async def test(engine: AsyncEngine) -> None:
        async with engine.execution_options(isolation_level="AUTOCOMMIT").connect() as connection:
            await connection.execute(authors.insert().values(name="ada"))
        async with engine.connect() as connection:  # the same pooled connection, set back
            assert await connection.get_isolation_level() == "SERIALIZABLE"
            await connection.execute(authors.insert().values(name="grace"))
            await connection.rollback()
            assert (await connection.scalars(select(authors.c.name))).all() == ["ada"]

    on_engine(url, test)


def test_sqlmodel(url: str) -> None:
    async def test(engine: AsyncEngine) -> None:
        async with engine.begin() as connection:
            await connection.run_sync(SQLModel.metadata.create_all)
        async with SQLModelSession(engine) as session:
            hero = Hero(name="Deadpond")
            session.add(hero)
            await session.commit()
            await session.refresh(hero)
            assert hero.id == 1
            found = await session.exec(sqlmodel_select(Hero).where(Hero.name == "Deadpond"))
            assert found.one().id == 1

    on_engine(url, test)


def test_an_async_creator(url: str, tmp_path: Path) -> None:
    async def create() -> Any:
        if ":///" in url:
            return await aiosqlite.connect(f"{tmp_path}/app.db")
        return await pylibsql.aconnect(url.replace("sqlite+aiolibsql", "http"))

    async def test(engine: AsyncEngine) -> None:
        async with engine.connect() as connection:
            assert await connection.scalar(text("SELECT 1")) == 1

    on_engine(url, test, async_creator=create)


# --- on a server only ------------------------------------------------------------------------------------------------


def test_concurrent_sessions(server_url: str) -> None:
    async def test(engine: AsyncEngine) -> None:
        async def insert(n: int) -> None:
            async with AsyncSession(engine) as session:
                session.add(Author(name=f"author {n}"))
                await session.commit()

        await asyncio.gather(*map(insert, range(10)))
        async with engine.connect() as connection:
            assert await connection.scalar(select(func.count()).select_from(authors)) == 10

    on_engine(remote(server_url), test)


def test_a_cancelled_session_gives_up_the_write_lock(server_url: str) -> None:
    async def test(engine: AsyncEngine) -> None:
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.5), AsyncSession(engine) as session:
                session.add(Author(name="ada"))
                await session.flush()
                await session.execute(text(SLOW))
        started = time.perf_counter()
        async with AsyncSession(engine) as session:
            session.add(Author(name="ada"))
            await session.commit()
        assert time.perf_counter() - started < 2

    on_engine(remote(server_url), test)


def test_an_engine_dropped_without_dispose(server_url: str) -> None:
    """The pool terminates a connection it finds garbage collected, where nothing can be awaited."""

    async def main() -> None:
        engine = create_async_engine(remote(server_url))
        connection = await engine.connect()
        assert await connection.scalar(text("SELECT 1")) == 1
        raw = (await connection.get_raw_connection()).dbapi_connection
        assert isinstance(raw, AsyncAdapt_libsql_connection)
        del connection
        gc.collect()
        with pytest.raises(sqlite3.ProgrammingError, match="closed database"):
            await raw.driver_connection.execute("SELECT 1")
        await engine.dispose()

    with pytest.warns(exc.SAWarning, match="garbage collector"):
        asyncio.run(main())


def test_the_listeners_connection(server_url: str) -> None:
    async def main() -> None:
        engine = create_async_engine(remote(server_url))

        @event.listens_for(engine.sync_engine, "connect")
        def check(connection: AsyncAdapt_libsql_connection, record: object) -> None:
            assert connection.execute("SELECT ?", (1,)).fetchall() == [(1,)]
            assert connection.run_async(lambda driver: driver.total_changes()) == 0
            connection.autocommit = True
            assert connection.autocommit is True
            connection.execute("BEGIN")
            assert connection.in_transaction
            connection.execute("COMMIT")
            connection.autocommit = sqlite3.LEGACY_TRANSACTION_CONTROL
            with pytest.raises(sqlite3.NotSupportedError, match="can't run inside the server"):
                connection.create_function("f", 1, abs)
            seen.append(connection)

        async with engine.connect():
            pass
        await engine.dispose()

    seen: list[object] = []
    asyncio.run(main())
    assert len(seen) == 1


def test_sqlite3_arguments(server_url: str) -> None:
    """What `connect()` ignores on a server is ignored here too, check_same_thread=False included, which most FastAPI
    apps pass; what it refuses is refused."""

    async def test(engine: AsyncEngine) -> None:
        pass

    on_engine(remote(server_url, "?timeout=3"), test, connect_args={"check_same_thread": False})
    with pytest.raises(exc.NotSupportedError, match="detect_types"):
        on_engine(remote(server_url, "?detect_types=1"), test)


def test_a_read_only_token(auth_server_url: str) -> None:
    async def write(engine: AsyncEngine) -> None:
        async with engine.begin() as connection:
            await connection.execute(authors.insert().values(name="ada"))

    async def read() -> None:
        engine = create_async_engine(remote(auth_server_url, "?mode=ro"), connect_args={"auth_token": READ_ONLY_TOKEN})
        async with engine.connect() as connection:
            assert (await connection.scalars(select(authors.c.name))).all() == ["ada"]
            tables = await connection.run_sync(lambda blocking: inspect(blocking).get_table_names())
            assert tables == ["authors", "books"]
            with pytest.raises(exc.OperationalError, match="attempt to write a readonly database"):
                await connection.execute(authors.insert().values(name="grace"))
        await engine.dispose()

    on_engine(remote(auth_server_url), write, connect_args={"auth_token": READ_WRITE_TOKEN})
    asyncio.run(read())
