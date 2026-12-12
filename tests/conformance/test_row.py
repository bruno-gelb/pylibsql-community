"""Rows by name and index behave like sqlite3.Row, with either factory: `sqlite3.Row` (which a remote connection
swaps for `pylibsql.Row`) and `pylibsql.Row` itself, which also works on stdlib cursors."""

import copy
import pickle
import sqlite3

import pytest

import pylibsql
from pylibsql import AnyConnection

SQL = "SELECT 1 AS a, 'x' AS B, 3 AS a2, NULL AS \"É\", 5 AS a"


@pytest.fixture(params=["sqlite3.Row", "pylibsql.Row"])
def rows(request: pytest.FixtureRequest, db: AnyConnection) -> AnyConnection:
    db.row_factory = sqlite3.Row if request.param == "sqlite3.Row" else pylibsql.Row
    return db


def test_by_index(rows: AnyConnection) -> None:
    row = rows.execute(SQL).fetchone()
    assert (row[0], row[1], row[-1], row[True]) == (1, "x", 5, "x")
    assert row[1:3] == ("x", 3)
    assert row[::2] == (1, 3, 5)
    with pytest.raises(IndexError, match="tuple index out of range"):
        row[9]
    with pytest.raises(IndexError, match="tuple index out of range"):
        row[-9]


def test_by_name(rows: AnyConnection) -> None:
    row = rows.execute(SQL).fetchone()
    assert (row["a"], row["A"], row["b"], row["B"], row["A2"], row["É"]) == (1, 1, "x", "x", 3, None)
    for missing in ("é", "zz", "a ", ""):  # case is folded for ASCII letters only
        with pytest.raises(IndexError, match="^No item with that key$"):
            row[missing]
    for bad in (1.0, b"a", None):
        with pytest.raises(IndexError, match="^Index must be int or string$"):
            row[bad]


def test_as_a_sequence_and_a_mapping(rows: AnyConnection) -> None:
    row = rows.execute(SQL).fetchone()
    assert row.keys() == ["a", "B", "a2", "É", "a"]
    assert len(row) == 5
    assert tuple(row) == (1, "x", 3, None, 5)
    assert list(reversed(row)) == [5, None, 3, "x", 1]
    assert dict(row) == {"a": 1, "B": "x", "a2": 3, "É": None}  # a repeated name gives its first column
    assert 1 in row
    assert "a" not in row  # `in` looks at the values


def test_equality_and_hash(rows: AnyConnection) -> None:
    row = rows.execute(SQL).fetchone()
    same = rows.execute(SQL).fetchone()
    assert row == same
    assert not row != same  # noqa: SIM202
    assert hash(row) == hash(same)
    assert row != tuple(row)
    assert row != rows.execute("SELECT 1 AS z, 'x', 3, NULL, 5").fetchone()
    assert rows.execute("SELECT 1 AS q").fetchone() != rows.execute("SELECT 1 AS Q").fetchone()
    assert len({row, same}) == 1
    with pytest.raises(TypeError, match="'<' not supported"):
        row < same  # noqa: B015


def test_not_picklable(rows: AnyConnection) -> None:
    row = rows.execute(SQL).fetchone()
    with pytest.raises(TypeError, match="cannot pickle '(sqlite3|pylibsql).Row' object"):
        pickle.dumps(row)
    with pytest.raises(TypeError, match="cannot pickle"):
        copy.copy(row)


def test_no_tuple_methods(rows: AnyConnection) -> None:
    row = rows.execute(SQL).fetchone()
    assert not isinstance(row, tuple)
    assert [name for name in dir(row) if not name.startswith("_")] == ["keys"]
    with pytest.raises(TypeError):
        row[0] = 2


def test_fetch_methods_and_iteration(rows: AnyConnection) -> None:
    sql = "SELECT 1 AS n UNION ALL SELECT 2 UNION ALL SELECT 3"
    cursor = rows.execute(sql)
    assert cursor.fetchone()["n"] == 1
    assert [row["n"] for row in cursor.fetchmany(1)] == [2]
    assert [row["n"] for row in cursor.fetchall()] == [3]
    assert [row["N"] for row in rows.execute(sql)] == [1, 2, 3]


def test_on_one_cursor_only(db: AnyConnection) -> None:
    cursor = db.cursor()
    cursor.row_factory = sqlite3.Row
    assert cursor.execute("SELECT 1 AS a").fetchone()["a"] == 1
    assert db.execute("SELECT 1 AS a").fetchone() == (1,)


def test_connection_keeps_the_factory_it_was_given(db: AnyConnection) -> None:
    db.row_factory = sqlite3.Row
    assert db.row_factory is sqlite3.Row
    assert db.cursor().row_factory is sqlite3.Row


@pytest.mark.blocking_only("the test's cursor is not an AsyncCursor but a wrapper")
def test_constructor(db: AnyConnection) -> None:
    cursor = db.execute("SELECT 1 AS a")
    row = pylibsql.Row(cursor, (1,))
    assert row["a"] == 1
    assert pylibsql.Row(db.cursor(), (1, 2)).keys() == []  # no statement yet: no names
    with pytest.raises(TypeError, match="Row\\(\\) argument 1 must be pylibsql.Cursor or sqlite3.Cursor, not object"):
        pylibsql.Row(object(), (1,))  # ty: ignore[invalid-argument-type]
    with pytest.raises(TypeError, match="Row\\(\\) argument 2 must be tuple, not list"):
        pylibsql.Row(cursor, [1])  # ty: ignore[invalid-argument-type]


def test_subclass_of_pylibsql_row(db: AnyConnection) -> None:
    class Named(pylibsql.Row):
        def __getattr__(self, name: str) -> object:
            return self[name]

    db.row_factory = Named
    row = db.execute("SELECT 1 AS a").fetchone()
    assert type(row) is Named
    assert row.a == 1


def test_repr() -> None:
    connection = sqlite3.connect(":memory:")
    assert repr(pylibsql.Row(connection.cursor(), ())).startswith("<pylibsql.Row object at 0x")
    connection.close()
