"""`Row`: sqlite3.Row in Python, for remote cursors (sqlite3's own class takes only sqlite3 cursors)."""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator, Sequence
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from pylibsql._cursor import BaseCursor

_ASCII_LOWER = str.maketrans("ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz")


class Row:
    """A result row by index and by column name, like `sqlite3.Row`.

    `row[0]`, `row[-1]` and slices (a tuple) by position; `row["name"]` by column name, ignoring ASCII case, the
    first column of that name if several have it; `keys()`, `len()`, iteration, `in` (on the values), `dict(row)`
    and `tuple(row)`. Rows are equal if their columns and values are; they hash, and don't order or pickle.

    A remote connection uses it whenever `row_factory` is `sqlite3.Row`. It works on stdlib cursors too.
    """

    __slots__ = ("_data", "_description")

    def __init__(self, cursor: BaseCursor | sqlite3.Cursor, data: tuple[Any, ...], /) -> None:
        from pylibsql._cursor import BaseCursor

        if not isinstance(cursor, BaseCursor | sqlite3.Cursor):
            raise TypeError(f"Row() argument 1 must be pylibsql.Cursor or sqlite3.Cursor, not {type(cursor).__name__}")
        if not isinstance(data, tuple):
            raise TypeError(f"Row() argument 2 must be tuple, not {type(data).__name__}")
        self._description = cursor.description
        self._data = data

    def keys(self) -> list[str]:
        return [column[0] for column in self._description or ()]

    def __getitem__(self, key: int | str | slice) -> Any:
        if isinstance(key, str):
            wanted = key.translate(_ASCII_LOWER)
            for index, column in enumerate(self._description or ()):
                if column[0].translate(_ASCII_LOWER) == wanted:
                    return self._data[index]
            raise IndexError("No item with that key")
        if isinstance(key, int | slice):
            return self._data[key]
        raise IndexError("Index must be int or string")

    def __len__(self) -> int:
        return len(self._data)

    def __iter__(self) -> Iterator[Any]:
        return iter(self._data)

    def __contains__(self, value: object) -> bool:
        return value in self._data

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Row):
            return NotImplemented
        return self._description == other._description and self._data == other._data

    def __hash__(self) -> int:
        return hash(self._description) ^ hash(self._data)

    def __reduce__(self) -> Any:
        raise TypeError("cannot pickle 'pylibsql.Row' object")


Row.__module__ = "pylibsql"


Sequence.register(Row)  # as sqlite3 registers its Row
