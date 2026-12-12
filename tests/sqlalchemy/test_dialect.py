"""The SQLAlchemy dialect: `sqlite+libsql://` URLs, the engine, the ORM and SQLite's upsert, on libsql-server."""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from sqlalchemy import (
    Engine,
    ForeignKey,
    Integer,
    String,
    create_engine,
    event,
    exc,
    func,
    inspect,
    literal,
    pool,
    select,
    text,
)
from sqlalchemy.dialects import sqlite
from sqlalchemy.engine import make_url
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column, relationship

import pylibsql
from pylibsql.sqlalchemy import SQLiteDialect_libsql
from tests.conftest import READ_ONLY_TOKEN, READ_WRITE_TOKEN


def connect_args(url: str) -> tuple[list[str], dict]:
    args, kwargs = SQLiteDialect_libsql().create_connect_args(make_url(url))
    return list(args), kwargs


# --- the URL ---------------------------------------------------------------------------------------------------------


def test_url_without_secure_is_http() -> None:
    assert connect_args("sqlite+libsql://127.0.0.1:8080") == (["http://127.0.0.1:8080"], {"check_same_thread": False})


def test_secure_url_is_https_and_keeps_the_token_and_mode_for_pylibsql() -> None:
    args, kwargs = connect_args("sqlite+libsql://db.example.com/?secure=true&authToken=t0k&mode=ro")
    assert args == ["https://db.example.com?authToken=t0k&mode=ro"]
    assert kwargs == {"check_same_thread": False}


def test_sqlite3_arguments_from_the_url_go_to_connect() -> None:
    args, kwargs = connect_args("sqlite+libsql://h?secure=false&check_same_thread=true&isolation_level=IMMEDIATE")
    assert args == ["http://h"]
    assert kwargs == {"check_same_thread": True, "isolation_level": "IMMEDIATE"}


def test_credentials_in_the_url_are_refused() -> None:
    with pytest.raises(exc.ArgumentError, match="authToken"):
        connect_args("sqlite+libsql://user:secret@db.example.com")


def test_a_path_without_a_host_is_a_local_file(tmp_path: Path) -> None:
    args, kwargs = connect_args(f"sqlite+libsql:///{tmp_path}/app.db")
    assert args == [f"{tmp_path}/app.db"]
    assert kwargs == {"check_same_thread": False}


def test_pool_classes() -> None:
    assert SQLiteDialect_libsql.get_pool_class(make_url("sqlite+libsql://h")) is pool.QueuePool
    assert SQLiteDialect_libsql.get_pool_class(make_url("sqlite+libsql:///app.db")) is pool.QueuePool
    assert SQLiteDialect_libsql.get_pool_class(make_url("sqlite+libsql://")) is pool.SingletonThreadPool


def test_the_entry_point_finds_the_dialect() -> None:
    engine = create_engine("sqlite+libsql://127.0.0.1:1")
    assert isinstance(engine.dialect, SQLiteDialect_libsql)
    assert engine.dialect.dbapi is pylibsql


# --- on a server -----------------------------------------------------------------------------------------------------


class Base(DeclarativeBase):
    pass


class Author(Base):
    __tablename__ = "authors"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    name: Mapped[str] = mapped_column(String(50), unique=True)
    books: Mapped[list[Book]] = relationship(back_populates="author", cascade="all, delete-orphan")


class Book(Base):
    __tablename__ = "books"
    id: Mapped[int] = mapped_column(primary_key=True)
    title: Mapped[str]
    author_id: Mapped[int] = mapped_column(ForeignKey("authors.id"))
    author: Mapped[Author] = relationship(back_populates="books")


authors = Base.metadata.tables["authors"]
books = Base.metadata.tables["books"]


@pytest.fixture
def engine(server_url: str) -> Iterator[Engine]:
    engine = create_engine(f"sqlite+libsql://{server_url.removeprefix('http://')}")
    yield engine
    engine.dispose()


@pytest.mark.remote
def test_engine_runs_sql_and_reads_the_server_version(engine: Engine) -> None:
    with engine.connect() as connection:
        assert connection.execute(text("SELECT 1 + 1")).scalar() == 2
        version = connection.execute(text("SELECT sqlite_version()")).scalar()
        assert isinstance(connection.connection.dbapi_connection, pylibsql.Connection)
    assert isinstance(engine.pool, pool.QueuePool)
    assert engine.dialect.server_version_info is not None
    assert ".".join(map(str, engine.dialect.server_version_info)) == version
    assert engine.dialect.insert_returning


@pytest.mark.remote
def test_orm_session_commits_and_rolls_back(engine: Engine) -> None:
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        session.add(Author(name="ada", books=[Book(title="notes"), Book(title="sketch")]))
        session.commit()
    with Session(engine) as session:
        session.add(Author(name="grace"))
        session.flush()
        session.rollback()
    with Session(engine) as session:
        authors = session.scalars(select(Author)).all()
        assert [author.name for author in authors] == ["ada"]
        assert sorted(book.title for book in authors[0].books) == ["notes", "sketch"]


@pytest.mark.remote
def test_orm_unique_violation_is_an_integrity_error(engine: Engine) -> None:
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        session.add_all([Author(name="ada"), Author(name="ada")])
        with pytest.raises(exc.IntegrityError) as raised:
            session.commit()
    assert isinstance(raised.value.orig, sqlite3.IntegrityError)


@pytest.mark.remote
def test_insert_on_conflict_do_update(engine: Engine) -> None:
    Base.metadata.create_all(engine)
    table = authors
    with engine.begin() as connection:
        connection.execute(sqlite.insert(table).values(id=1, name="ada"))
        upsert = sqlite.insert(table).values(id=1, name="lovelace")
        upsert = upsert.on_conflict_do_update(index_elements=[table.c.id], set_={"name": upsert.excluded.name})
        connection.execute(upsert)
        returned = connection.execute(
            sqlite.insert(table).values(name="grace").on_conflict_do_nothing().returning(table.c.id)
        ).scalar()
    with engine.connect() as connection:
        assert connection.execute(select(table.c.id, table.c.name).order_by(table.c.id)).all() == [
            (1, "lovelace"),
            (returned, "grace"),
        ]


@pytest.mark.remote
def test_connect_event_listeners_run_on_each_new_connection(engine: Engine) -> None:
    seen = []

    @event.listens_for(engine, "connect")
    def on_connect(dbapi_connection: pylibsql.Connection, record: object) -> None:
        seen.append(dbapi_connection)
        dbapi_connection.execute("PRAGMA foreign_keys = ON")

    Base.metadata.create_all(engine)
    with engine.connect() as connection:
        assert connection.execute(text("PRAGMA foreign_keys")).scalar() == 1
        with pytest.raises(exc.IntegrityError):
            connection.execute(books.insert().values(title="orphan", author_id=42))
    assert len(seen) == 1
    assert isinstance(seen[0], pylibsql.Connection)


@pytest.mark.remote
def test_foreign_keys_are_off_as_in_sqlite(engine: Engine) -> None:
    with engine.connect() as connection:
        assert connection.execute(text("PRAGMA foreign_keys")).scalar() == 0


@pytest.mark.remote
def test_regexp_and_floor_come_from_the_server(engine: Engine) -> None:
    with engine.connect() as connection:
        assert connection.execute(select(func.floor(2.5))).scalar() == 2
        assert connection.execute(select(literal("abc").regexp_match("b"))).scalar() == 1


@pytest.mark.remote
def test_isolation_levels(engine: Engine) -> None:
    Base.metadata.create_all(engine)
    with engine.connect() as connection:
        assert connection.get_isolation_level() == "SERIALIZABLE"
    autocommit = engine.execution_options(isolation_level="AUTOCOMMIT")
    with autocommit.connect() as connection:
        connection.execute(authors.insert().values(name="ada"))
    with engine.connect() as connection:  # the same pooled connection, set back to SERIALIZABLE
        dbapi_connection = connection.connection.dbapi_connection
        assert isinstance(dbapi_connection, pylibsql.Connection)
        assert dbapi_connection.isolation_level == ""
        assert connection.execute(select(func.count()).select_from(authors)).scalar() == 1
    uncommitted = engine.execution_options(isolation_level="READ UNCOMMITTED")
    with pytest.raises(exc.ArgumentError, match="SERIALIZABLE and AUTOCOMMIT"), uncommitted.connect():
        pass


@pytest.mark.remote
def test_pooled_connections_move_between_threads(engine: Engine) -> None:
    Base.metadata.create_all(engine)

    def insert(name: str) -> None:
        with Session(engine) as session:
            session.add(Author(name=name))
            session.commit()

    with ThreadPoolExecutor(4) as executor:
        for done in [executor.submit(insert, f"author {n}") for n in range(4)]:
            done.result()
    with Session(engine) as session:
        assert session.scalar(select(func.count()).select_from(Author)) == 4


# --- with a read-only token, on a server with auth ---------------------------------------------------------------------


def auth_engine(server_url: str, token: str, query: str = "") -> Engine:
    url = f"sqlite+libsql://{server_url.removeprefix('http://')}/{query}"
    return create_engine(url, connect_args={"auth_token": token})


@pytest.mark.remote
def test_a_read_only_token_reads_with_mode_ro(auth_server_url: str) -> None:
    writer = auth_engine(auth_server_url, READ_WRITE_TOKEN)
    Base.metadata.create_all(writer)
    with Session(writer) as session:
        session.add(Author(name="ada", books=[Book(title="notes")]))
        session.commit()
    writer.dispose()

    reader = auth_engine(auth_server_url, READ_ONLY_TOKEN, "?mode=ro")
    with Session(reader) as session:
        assert session.scalars(select(Author)).one().books[0].title == "notes"
    with reader.connect() as connection:
        assert connection.get_isolation_level() == "SERIALIZABLE"
        assert inspect(connection).get_table_names() == ["authors", "books"]
        with pytest.raises(exc.OperationalError, match="attempt to write a readonly database"):
            connection.execute(authors.insert().values(name="grace"))
    reader.dispose()


@pytest.mark.remote
def test_a_read_only_token_without_mode_ro_is_refused_on_connect(auth_server_url: str) -> None:
    engine = auth_engine(auth_server_url, READ_ONLY_TOKEN)
    with pytest.raises(exc.OperationalError, match="Write permission"):
        engine.connect()
    engine.dispose()


def test_a_local_file_works_as_with_pysqlite(tmp_path: Path) -> None:
    engine = create_engine(f"sqlite+libsql:///{tmp_path}/app.db")
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        session.add(Author(name="ada"))
        session.commit()
        assert session.scalar(select(Author.name).where(Author.name.regexp_match("^a"))) == "ada"
        assert isinstance(session.connection().connection.dbapi_connection, sqlite3.Connection)
    engine.dispose()
