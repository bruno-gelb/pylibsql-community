"""Parameters bind like sqlite3's: every placeholder style, the errors for parameters that don't fit the statement,
adapters and `__conform__`, and `text_factory`."""

import array
import collections
import decimal
import sqlite3
import sys
from collections.abc import Iterator

import pytest

from pylibsql import AnyConnection


@pytest.fixture
def adapters() -> Iterator[None]:
    """Lets a test register adapters; they are gone after it."""
    saved = dict(sqlite3.adapters)
    yield
    sqlite3.adapters.clear()
    sqlite3.adapters.update(saved)


def one(db: AnyConnection, sql: str, parameters: object = ()) -> tuple:
    return db.execute(sql, parameters).fetchone()  # ty: ignore[invalid-argument-type]


# --- placeholder styles ----------------------------------------------------------------------------------------------


def test_qmark(db: AnyConnection) -> None:
    assert one(db, "SELECT ?, ?", (1, "a")) == (1, "a")
    assert one(db, "SELECT ?, ?", [None, b"\x00"]) == (None, b"\x00")


def test_numbered(db: AnyConnection) -> None:
    assert one(db, "SELECT ?2, ?1, ?2", (1, 2)) == (2, 1, 2)
    assert one(db, "SELECT ?3, ?", (1, 2, 3, 4)) == (3, 4)  # a bare ? takes the index after the highest


@pytest.mark.parametrize("prefix", [":", "@", "$"])
def test_named(db: AnyConnection, prefix: str) -> None:
    assert one(db, f"SELECT {prefix}a, {prefix}b, {prefix}a", {"a": 1, "b": 2}) == (1, 2, 1)


def test_named_extras_are_ignored(db: AnyConnection) -> None:
    assert one(db, "SELECT :a", {"a": 1, "unused": 2}) == (1,)


def test_named_unicode(db: AnyConnection) -> None:
    assert one(db, "SELECT :é, :ab_1$", {"é": 1, "ab_1$": 2}) == (1, 2)


def test_named_tcl_style(db: AnyConnection, backend: str) -> None:
    if backend == "remote":  # libsql-server's own SQL parser refuses names SQLite takes
        with pytest.raises(sqlite3.OperationalError, match="unrecognized token"):
            db.execute("SELECT $a::b", {"a::b": 2})
    else:
        assert one(db, "SELECT $a::b", {"a::b": 2}) == (2,)


def test_placeholders_in_strings_identifiers_and_comments_do_not_count(db: AnyConnection) -> None:
    sql = "SELECT '?' AS \"?b\", ':a' AS [?c], ? AS `:d` /* :e ? */ -- ?\n"
    assert one(db, sql, (1,)) == ("?", ":a", 1)
    assert one(db, "SELECT 'it''s ?', ?", (1,)) == ("it's ?", 1)


def test_parameter_containers(db: AnyConnection) -> None:
    point = collections.namedtuple("point", "x y")
    assert one(db, "SELECT ?, ?", point(1, 2)) == (1, 2)

    class Defaults(dict):
        def __missing__(self, key: str) -> int:
            return 42

    assert one(db, "SELECT :anything", Defaults()) == (42,)
    assert one(db, "SELECT ?, ?", "ab") == ("a", "b")  # a str is a sequence, as in sqlite3


# --- parameters that don't fit ---------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("sql", "parameters", "uses", "supplied"),
    [
        ("SELECT ?, ?", (1,), 2, 1),
        ("SELECT ?", (1, 2), 1, 2),
        ("SELECT ?", (), 1, 0),
        ("SELECT ?3", (1, 2), 3, 2),
        ("SELECT 1", (1,), 0, 1),
        ("", (1,), 0, 1),
        ("-- a comment", (1,), 0, 1),
    ],
)
def test_wrong_number_of_parameters(db: AnyConnection, sql: str, parameters: tuple, uses: int, supplied: int) -> None:
    message = (
        f"^Incorrect number of bindings supplied. The current statement uses {uses}, and there are {supplied} "
        "supplied.$"
    )
    with pytest.raises(sqlite3.ProgrammingError, match=message):
        db.execute(sql, parameters)


def test_missing_named_parameter(db: AnyConnection) -> None:
    with pytest.raises(sqlite3.ProgrammingError, match="^You did not supply a value for binding parameter :a.$"):
        db.execute("SELECT :a", {"b": 1})


@pytest.mark.parametrize(
    ("sql", "message"),
    [
        ("SELECT :a", r"^Binding 1 \(':a'\) is a named parameter, but you supplied a sequence"),
        ("SELECT ?, :a", r"^Binding 2 \(':a'\) is a named parameter, but you supplied a sequence"),
        ("SELECT ?2, :a", r"^Binding 3 \(':a'\) is a named parameter, but you supplied a sequence"),
    ],
)
@pytest.mark.skipif(sys.version_info < (3, 14), reason="a deprecation warning before 3.14: the tests below")
def test_named_placeholders_with_a_sequence(db: AnyConnection, sql: str, message: str) -> None:
    with pytest.raises(sqlite3.ProgrammingError, match=message):
        db.execute(sql, tuple(range(sql.count("?") + sql.count(":") + (1 if "?2" in sql else 0))))


@pytest.mark.skipif(sys.version_info >= (3, 14), reason="an error since 3.14: the test above")
def test_named_placeholders_with_a_sequence_before_3_14(db: AnyConnection, api: str) -> None:
    db.execute("CREATE TABLE t (a, b)")
    message = r"^Binding 1 \(':a'\) is a named parameter, .* Starting with Python 3.14 an sqlite3.ProgrammingError"
    with pytest.warns(DeprecationWarning, match=message) as caught:
        assert db.execute("SELECT :a, @b, :a", (1, "x")).fetchall() == [(1, "x", 1)]
    assert [str(warning.message)[:16] for warning in caught] == ["Binding 1 (':a')", "Binding 2 ('@b')"]
    if api != "async":  # there the test doesn't await it itself; see tests/unit/test_async.py
        assert caught[0].filename == __file__
    with pytest.warns(DeprecationWarning, match=message):
        db.executemany("INSERT INTO t VALUES (:a, :b)", [(1, 2), (3, 4)])
    assert db.execute("SELECT a, b FROM t ORDER BY a").fetchall() == [(1, 2), (3, 4)]


@pytest.mark.skipif(sys.version_info >= (3, 14), reason="an error since 3.14: the test above")
@pytest.mark.parametrize("sql", ["SELECT ?, :a", "SELECT :a, ?", "SELECT ?1, :a"])
def test_mixed_placeholders_with_a_sequence_before_3_14(db: AnyConnection, backend: str, sql: str) -> None:
    if backend == "remote":  # Hrana can't send positional and named args together
        with pytest.raises(sqlite3.ProgrammingError, match="is a named parameter, but you supplied a sequence"):
            db.execute(sql, (1, 2))
    else:
        with pytest.warns(DeprecationWarning, match="is a named parameter, but you supplied a sequence"):
            assert db.execute(sql, (1, 2)).fetchall() == [(1, 2)]


@pytest.mark.parametrize(("sql", "index"), [("SELECT ?", 1), ("SELECT :a, ?", 2), ("SELECT ?2", 1)])
def test_nameless_placeholders_with_a_dict(db: AnyConnection, sql: str, index: int) -> None:
    message = f"^Binding {index} has no name, but you supplied a dictionary \\(which has only names\\).$"
    with pytest.raises(sqlite3.ProgrammingError, match=message):
        db.execute(sql, {"a": 1, "2": 2})


@pytest.mark.parametrize("parameters", [None, {1}, (x for x in [1]), 1])
def test_parameters_of_unsupported_type(db: AnyConnection, parameters: object) -> None:
    with pytest.raises(sqlite3.ProgrammingError, match="^parameters are of unsupported type$"):
        db.execute("SELECT 1", parameters)  # ty: ignore[invalid-argument-type]


def test_errors_raised_while_reading_parameters_propagate(db: AnyConnection) -> None:
    class Broken(dict):
        def __getitem__(self, key: str) -> object:
            raise ValueError("broken")

    with pytest.raises(ValueError, match="broken"):
        db.execute("SELECT :a", Broken(a=1))

    class NoLength:
        def __getitem__(self, index: int) -> int:
            return 1

    with pytest.raises(TypeError, match="has no len"):
        db.execute("SELECT ?", NoLength())  # ty: ignore[invalid-argument-type]


def test_a_second_statement_is_refused_before_parameters_are_checked(db: AnyConnection) -> None:
    with pytest.raises(sqlite3.ProgrammingError, match="^You can only execute one statement at a time.$"):
        db.execute("SELECT ?; SELECT ?", ())


# --- values ----------------------------------------------------------------------------------------------------------


def test_native_values(db: AnyConnection) -> None:
    values = (None, 1, -(2**63), 2**63 - 1, 1.5, "é", b"\x00\xff", True, False)
    assert one(db, "SELECT " + ", ".join("?" * len(values)), values) == (None, 1, -(2**63), 2**63 - 1, 1.5, "é",
                                                                           b"\x00\xff", 1, 0)  # fmt: skip


def test_buffers_are_blobs(db: AnyConnection) -> None:
    values = (bytearray(b"a"), memoryview(b"b"), array.array("b", [1, 2]))
    assert one(db, "SELECT ?, ?, ?", values) == (b"a", b"b", b"\x01\x02")


def test_subclasses_of_native_types(db: AnyConnection) -> None:
    class Text(str):
        pass

    class Number(int):
        pass

    assert one(db, "SELECT ?, typeof(?)", (Text("x"), Number(3))) == ("x", "integer")


def test_nan_is_null(db: AnyConnection) -> None:
    assert one(db, "SELECT ?", (float("nan"),)) == (None,)


def test_integer_overflow(db: AnyConnection) -> None:
    with pytest.raises(OverflowError, match="Python int too large to convert to SQLite INTEGER"):
        db.execute("SELECT ?", (2**63,))


def test_lone_surrogate(db: AnyConnection) -> None:
    with pytest.raises(UnicodeEncodeError):
        db.execute("SELECT ?", ("\ud800",))


@pytest.mark.parametrize(
    ("value", "type_name"), [(object(), "object"), ([1], "list"), (decimal.Decimal(1), "decimal.Decimal")]
)
def test_unsupported_values(db: AnyConnection, value: object, type_name: str) -> None:
    message = f"^Error binding parameter 2: type '{type_name}' is not supported$"
    with pytest.raises(sqlite3.ProgrammingError, match=message):
        db.execute("SELECT ?, ?", (1, value))
    with pytest.raises(sqlite3.ProgrammingError, match=message.replace("2", "1")):
        db.execute("SELECT :v", {"v": value})


def test_unsupported_value_of_a_python_class(db: AnyConnection) -> None:
    class Point:
        pass

    with pytest.raises(sqlite3.ProgrammingError, match="^Error binding parameter 1: type 'Point' is not supported$"):
        db.execute("SELECT ?", (Point(),))


# --- adapters --------------------------------------------------------------------------------------------------------


@pytest.mark.usefixtures("adapters")
def test_registered_adapter(db: AnyConnection) -> None:
    sqlite3.register_adapter(decimal.Decimal, str)
    assert one(db, "SELECT ?", (decimal.Decimal("1.5"),)) == ("1.5",)
    assert one(db, "SELECT :d", {"d": decimal.Decimal("2.5")}) == ("2.5",)


@pytest.mark.usefixtures("adapters")
def test_adapter_for_a_base_type_applies_to_all_of_it(db: AnyConnection) -> None:
    sqlite3.register_adapter(int, lambda n: n * 10)
    assert one(db, "SELECT ?, ?", (1, 2.5)) == (10, 2.5)


@pytest.mark.usefixtures("adapters")
def test_adapter_is_for_the_exact_type(db: AnyConnection) -> None:
    class Money(decimal.Decimal):
        pass

    sqlite3.register_adapter(decimal.Decimal, str)
    with pytest.raises(sqlite3.ProgrammingError, match="type 'Money' is not supported"):
        db.execute("SELECT ?", (Money(1),))


@pytest.mark.usefixtures("adapters")
def test_adapter_errors_propagate(db: AnyConnection) -> None:
    class Bad:
        pass

    sqlite3.register_adapter(Bad, lambda bad: 1 / 0)
    with pytest.raises(ZeroDivisionError):
        db.execute("SELECT ?", (Bad(),))


@pytest.mark.usefixtures("adapters")
def test_adapter_returning_an_unsupported_value(db: AnyConnection) -> None:
    class Bad:
        pass

    sqlite3.register_adapter(Bad, lambda bad: [bad])  # ty: ignore[invalid-argument-type]
    with pytest.raises(sqlite3.ProgrammingError, match="^Error binding parameter 1: type 'list' is not supported$"):
        db.execute("SELECT ?", (Bad(),))


def test_conform(db: AnyConnection) -> None:
    class Point:
        def __conform__(self, protocol: type) -> str | None:
            return "1;2" if protocol is sqlite3.PrepareProtocol else None

    class Refuses:
        def __conform__(self, protocol: type) -> None:
            return None

    assert one(db, "SELECT ?", (Point(),)) == ("1;2",)
    with pytest.raises(sqlite3.ProgrammingError, match="type 'Refuses' is not supported"):
        db.execute("SELECT ?", (Refuses(),))


# --- text_factory ----------------------------------------------------------------------------------------------------


def test_text_factory(db: AnyConnection) -> None:
    assert db.text_factory is str
    db.text_factory = bytes
    assert one(db, "SELECT 'é', 1, x'00', NULL") == ("é".encode(), 1, b"\x00", None)
    db.text_factory = lambda data: data.decode().upper()
    assert one(db, "SELECT 'abc', 'é'") == ("ABC", "É")
    db.text_factory = str
    assert one(db, "SELECT 'abc'") == ("abc",)


def test_text_factory_applies_when_rows_are_fetched(db: AnyConnection) -> None:
    cursor = db.execute("SELECT 'a'")
    db.text_factory = bytes
    assert cursor.fetchone() == (b"a",)


def test_text_factory_that_is_not_callable(db: AnyConnection) -> None:
    db.text_factory = 5  # ty: ignore[invalid-assignment]
    with pytest.raises(TypeError, match="'int' object is not callable"):
        db.execute("SELECT 'a'").fetchone()
