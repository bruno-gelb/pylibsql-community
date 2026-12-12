"""Alembic on libsql-server: batch migrations up and down, autogenerate's comparison, and reflection.

Batch mode is how Alembic alters a SQLite table: it creates a copy with the new schema, copies the rows over, drops the
old table and renames the copy, all in the migration's transaction. Every step of that runs here against the server.
"""

import io
import textwrap
from collections.abc import Iterator
from pathlib import Path

import pytest
from alembic import command
from alembic.autogenerate import compare_metadata
from alembic.config import Config
from alembic.migration import MigrationContext
from sqlalchemy import (
    CheckConstraint,
    Column,
    Engine,
    ForeignKey,
    Index,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    UniqueConstraint,
    create_engine,
    inspect,
    text,
)

pytestmark = pytest.mark.remote

ENV = """
from alembic import context
from sqlalchemy import create_engine

engine = create_engine(context.config.get_main_option("sqlalchemy.url"))
with engine.connect() as connection:
    context.configure(connection=connection, render_as_batch=True)
    with context.begin_transaction():
        context.run_migrations()
engine.dispose()
"""

CREATE = """
import sqlalchemy as sa
from alembic import op

revision = "0001"
down_revision = None


def upgrade():
    op.create_table(
        "users",
        sa.Column("id", sa.Integer, primary_key=True),
        sa.Column("name", sa.String(50), nullable=False),
    )
    op.create_table(
        "posts",
        sa.Column("id", sa.Integer, primary_key=True),
        sa.Column("user_id", sa.Integer, sa.ForeignKey("users.id"), nullable=False),
        sa.Column("body", sa.Text),
    )


def downgrade():
    op.drop_table("posts")
    op.drop_table("users")
"""

ALTER = """
import sqlalchemy as sa
from alembic import op

revision = "0002"
down_revision = "0001"


def upgrade():
    with op.batch_alter_table("users") as batch:
        batch.add_column(sa.Column("email", sa.String(100)))
        batch.alter_column("name", type_=sa.String(100), existing_nullable=False)
        batch.create_unique_constraint("uq_users_email", ["email"])
        batch.create_check_constraint("ck_users_name", "length(name) > 0")
    with op.batch_alter_table("posts") as batch:
        batch.alter_column("body", new_column_name="text")
        batch.create_index("ix_posts_user_id", ["user_id"])
    op.execute("UPDATE users SET email = name || '@example.com'")


def downgrade():
    with op.batch_alter_table("posts") as batch:
        batch.drop_index("ix_posts_user_id")
        batch.alter_column("text", new_column_name="body")
    with op.batch_alter_table("users") as batch:
        batch.drop_constraint("ck_users_name", type_="check")
        batch.drop_constraint("uq_users_email", type_="unique")
        batch.alter_column("name", type_=sa.String(50), existing_nullable=False)
        batch.drop_column("email")
"""


def alembic_url(server_url: str) -> str:
    return f"sqlite+libsql://{server_url.removeprefix('http://')}"


@pytest.fixture(params=["sync", "async"])
def config(server_url: str, tmp_path: Path, request: pytest.FixtureRequest) -> Config:
    """An Alembic project with two migrations, the second of them in batch mode; with an engine of its own, or made by
    `alembic init --template async`, as it comes."""
    if request.param == "async":
        project = tmp_path / "project"
        config = Config(tmp_path / "alembic.ini", stdout=io.StringIO())
        command.init(config, str(project), template="async")
        (project / "versions" / "0001_create.py").write_text(CREATE)
        (project / "versions" / "0002_alter.py").write_text(ALTER)
        config.set_main_option("script_location", str(project))
        config.set_main_option("sqlalchemy.url", alembic_url(server_url).replace("libsql", "aiolibsql"))
        return config
    (tmp_path / "versions").mkdir()
    (tmp_path / "env.py").write_text(textwrap.dedent(ENV))
    (tmp_path / "versions" / "0001_create.py").write_text(CREATE)
    (tmp_path / "versions" / "0002_alter.py").write_text(ALTER)
    config = Config()
    config.set_main_option("script_location", str(tmp_path))
    config.set_main_option("sqlalchemy.url", alembic_url(server_url))
    return config


@pytest.fixture
def engine(server_url: str) -> Iterator[Engine]:
    engine = create_engine(alembic_url(server_url))
    yield engine
    engine.dispose()


def target() -> MetaData:
    """The schema after 0002, as an app would declare it."""
    metadata = MetaData()
    Table(
        "users",
        metadata,
        Column("id", Integer, primary_key=True),
        Column("name", String(100), nullable=False),
        Column("email", String(100)),
        UniqueConstraint("email", name="uq_users_email"),
        CheckConstraint("length(name) > 0", name="ck_users_name"),
    )
    Table(
        "posts",
        metadata,
        Column("id", Integer, primary_key=True),
        Column("user_id", Integer, ForeignKey("users.id"), nullable=False),
        Column("text", Text),
        Index("ix_posts_user_id", "user_id"),
    )
    return metadata


def test_batch_migrations_go_up_and_down_and_keep_the_rows(config: Config, engine: Engine) -> None:
    command.upgrade(config, "0001")
    with engine.begin() as connection:
        connection.execute(text("INSERT INTO users (id, name) VALUES (1, 'ada'), (2, 'grace')"))
        connection.execute(text("INSERT INTO posts (user_id, body) VALUES (1, 'notes'), (2, 'compiler')"))

    command.upgrade(config, "head")
    schema = inspect(engine)
    assert {column["name"]: str(column["type"]) for column in schema.get_columns("users")} == {
        "id": "INTEGER",
        "name": "VARCHAR(100)",
        "email": "VARCHAR(100)",
    }
    assert [constraint["name"] for constraint in schema.get_unique_constraints("users")] == ["uq_users_email"]
    assert [index["name"] for index in schema.get_indexes("posts")] == ["ix_posts_user_id"]
    with engine.connect() as connection:
        assert connection.execute(text("SELECT id, name, email FROM users ORDER BY id")).all() == [
            (1, "ada", "ada@example.com"),
            (2, "grace", "grace@example.com"),
        ]
        assert connection.execute(text("SELECT user_id, text FROM posts ORDER BY id")).all() == [
            (1, "notes"),
            (2, "compiler"),
        ]
        # the copy of the table kept the foreign key and the check constraint
        assert connection.execute(text("PRAGMA foreign_key_list(posts)")).all()[0][2] == "users"
        connection.execute(text("PRAGMA foreign_keys = ON"))
        with pytest.raises(Exception, match="CHECK constraint failed"):
            connection.execute(text("INSERT INTO users (name) VALUES ('')"))

    command.downgrade(config, "0001")
    schema = inspect(engine)
    assert [column["name"] for column in schema.get_columns("users")] == ["id", "name"]
    assert [column["name"] for column in schema.get_columns("posts")] == ["id", "user_id", "body"]
    with engine.connect() as connection:
        assert connection.execute(text("SELECT body FROM posts ORDER BY id")).scalars().all() == ["notes", "compiler"]

    command.downgrade(config, "base")
    assert inspect(engine).get_table_names() == ["alembic_version"]


def test_autogenerate_sees_no_difference_after_the_migrations(config: Config, engine: Engine) -> None:
    command.upgrade(config, "head")
    with engine.connect() as connection:
        context = MigrationContext.configure(connection, opts={"compare_type": True})
        assert compare_metadata(context, target()) == []


def test_autogenerate_sees_what_the_migrations_lack(config: Config, engine: Engine) -> None:
    command.upgrade(config, "0001")
    with engine.connect() as connection:
        context = MigrationContext.configure(connection)
        differences = {str(difference[0]) for difference in compare_metadata(context, target())}
    assert {"add_column", "add_index"} <= differences


def test_create_all_and_reflection(engine: Engine) -> None:
    metadata = MetaData()
    Table(
        "teams",
        metadata,
        Column("id", Integer, primary_key=True),
        Column("name", String(40), nullable=False, unique=True),
    )
    Table(
        "players",
        metadata,
        Column("id", Integer, primary_key=True),
        Column("team_id", Integer, ForeignKey("teams.id", ondelete="CASCADE")),
        Column("nick", String(20), nullable=False, server_default="anon"),
        Column("score", Integer, CheckConstraint("score >= 0", name="ck_score")),
        Index("ix_players_nick", "nick", unique=True),
    )
    metadata.create_all(engine)
    with engine.begin() as connection:
        connection.execute(text("CREATE VIEW top AS SELECT nick FROM players ORDER BY score DESC"))

    schema = inspect(engine)
    assert sorted(schema.get_table_names()) == ["players", "teams"]
    assert schema.get_view_names() == ["top"]
    columns = {column["name"]: column for column in schema.get_columns("players")}
    assert str(columns["nick"]["type"]) == "VARCHAR(20)"
    assert columns["nick"]["nullable"] is False
    assert columns["nick"]["default"] == "'anon'"
    assert schema.get_pk_constraint("players")["constrained_columns"] == ["id"]
    (foreign_key,) = schema.get_foreign_keys("players")
    assert foreign_key["referred_table"] == "teams"
    assert foreign_key["referred_columns"] == ["id"]
    assert foreign_key["options"] == {"ondelete": "CASCADE"}
    assert schema.get_indexes("players") == [
        {"name": "ix_players_nick", "column_names": ["nick"], "unique": 1, "dialect_options": {}}
    ]
    assert [constraint["column_names"] for constraint in schema.get_unique_constraints("teams")] == [["name"]]
    assert schema.get_check_constraints("players") == [{"name": "ck_score", "sqltext": "score >= 0"}]

    reflected = MetaData()
    reflected.reflect(engine)
    assert set(reflected.tables) == {"players", "teams"}

    with engine.begin() as connection:
        connection.execute(text("DROP VIEW top"))
    metadata.drop_all(engine)
    assert inspect(engine).get_table_names() == []
