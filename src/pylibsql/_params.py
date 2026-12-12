"""Binding parameters the way sqlite3 does it, for a statement that runs on a server.

sqlite3 checks the parameters against the statement SQLite has prepared: how many it uses and their names. The
statement is prepared on the server here, so `placeholders()` finds the same thing in the SQL with SQLite's rules,
and `bind()` checks the parameters against it with sqlite3's errors, adapts each value as sqlite3 does
(`sqlite3.register_adapter`, `__conform__`) and returns them as Hrana args.
"""

import base64
import os
import sqlite3
import sys
import warnings
from collections.abc import Callable
from typing import Any

from pylibsql import _hrana as hrana

type Placeholders = list[str | None]
"""The statement's parameters by index (index 1 first): the name as written (":a", "@a", "$a", "?2"), or None for a
nameless `?` and for an index no placeholder takes."""

_PACKAGE = os.path.dirname(__file__) + os.sep
"""Warnings skip the frames in here, so they point at the caller's line."""

_BASE_TYPES = (int, float, str, bytearray)


type Span = tuple[int, int, int]
"""Where a placeholder is in the SQL, and its index: (start, end, index)."""


def placeholders(sql: str) -> Placeholders | None:
    """The parameters of the one statement in `sql`, numbered as SQLite numbers them.

    None if more than whitespace and comments follows the first `;`: that is a second statement (or a trigger body,
    whose `;` would need SQLite's parser to tell apart), and the server is left to refuse or run it.
    """
    scanned = _scan(sql)
    return None if scanned is None else scanned[0]


def expand(sql: str, args: list[hrana.Json], named_args: dict[str, hrana.Json]) -> str:
    """The statement with its parameters written in as SQL literals, as SQLite's `sqlite3_expanded_sql()` writes
    them: what sqlite3 hands a trace callback."""
    scanned = _scan(sql)
    if scanned is None:
        return sql
    slots, spans = scanned
    values: dict[int, hrana.Json] = dict(enumerate(args, start=1))
    for index, name in enumerate(slots, start=1):
        if name is not None and name in named_args:
            values[index] = named_args[name]
    parts: list[str] = []
    position = 0
    for start, end, index in spans:
        parts += [sql[position:start], _literal(values.get(index))]
        position = end
    parts.append(sql[position:])
    return "".join(parts)


def _literal(value: hrana.Json | None) -> str:
    match value:
        case {"type": "integer", "value": number}:
            return str(number)
        case {"type": "float", "value": number}:
            text = f"{number:.15g}"  # SQLite's %!.15g: always with a decimal point
            if "." not in text and text[-1:].isdigit():  # not inf or nan
                mantissa, e, exponent = text.partition("e")
                text = f"{mantissa}.0{e}{exponent}"
            return text
        case {"type": "text", "value": text}:
            return "'" + str(text).replace("'", "''") + "'"
        case {"type": "blob", "base64": str(data)}:
            return "x'" + base64.b64decode(data + "=" * (-len(data) % 4)).hex() + "'"
        case _:
            return "NULL"


def _scan(sql: str) -> tuple[Placeholders, list[Span]] | None:
    """The statement's parameters by index, and where each placeholder is; None if a second statement follows."""
    names: dict[str, int] = {}
    slots: dict[int, str | None] = {}
    spans: list[Span] = []
    count = 0
    i, end = 0, len(sql)
    ended = False
    while i < end:
        char = sql[i]
        if char.isspace():
            i += 1
        elif sql.startswith("--", i):
            newline = sql.find("\n", i)
            i = end if newline < 0 else newline + 1
        elif sql.startswith("/*", i):
            close = sql.find("*/", i + 2)
            i = end if close < 0 else close + 2
        elif ended:
            return None
        elif char == ";":
            ended = True
            i += 1
        elif char in "'\"`":
            i = _skip_quoted(sql, i, char)
        elif char == "[":
            close = sql.find("]", i)
            i = end if close < 0 else close + 1
        elif char == "?":
            j = i + 1
            while j < end and sql[j].isdigit():
                j += 1
            if j > i + 1:
                index = int(sql[i + 1 : j])
                slots.setdefault(index, sql[i:j])
            else:
                index = count + 1
                slots[index] = None
            count = max(count, index)
            spans.append((i, j, index))
            i = j
        elif char in ":@$":
            j = _skip_name(sql, i + 1, dollar=char == "$")
            if j == i + 1:  # a lone ":" is SQLite's error to report
                i += 1
                continue
            name = sql[i:j]
            if name not in names:
                count += 1
                names[name] = count
                slots[count] = name
            spans.append((i, j, names[name]))
            i = j
        elif _is_id_char(char):
            i = _skip_name(sql, i, dollar=False)
        else:
            i += 1
    return [slots.get(index) for index in range(1, count + 1)], spans


def one_statement(sql: str) -> str:
    """`sql` without what follows its first statement, if that is only comments and whitespace; raise sqlite3's
    ProgrammingError if another statement follows.

    The server ignores anything after the first statement that doesn't parse as one (`select 1; /* */ a`) and
    refuses an unclosed comment there (`select 1; /*`); SQLite does the reverse, so pylibsql decides here.
    """
    i, end = 0, len(sql)
    while i < end:
        char = sql[i]
        if sql.startswith("--", i):
            newline = sql.find("\n", i)
            i = end if newline < 0 else newline + 1
        elif sql.startswith("/*", i):
            close = sql.find("*/", i + 2)
            i = end if close < 0 else close + 2
        elif char in "'\"`":
            i = _skip_quoted(sql, i, char)
        elif char == "[":
            close = sql.find("]", i)
            i = end if close < 0 else close + 1
        elif char == ";" and sqlite3.complete_statement(sql[: i + 1]):  # not a `;` inside a trigger body
            if not _only_comments(sql, i + 1):
                raise sqlite3.ProgrammingError("You can only execute one statement at a time.")
            return sql[: i + 1]
        else:
            i += 1
    return sql


def _only_comments(sql: str, i: int) -> bool:
    end = len(sql)
    while i < end:
        if sql[i].isspace():
            i += 1
        elif sql.startswith("--", i):
            newline = sql.find("\n", i)
            i = end if newline < 0 else newline + 1
        elif sql.startswith("/*", i):  # an unclosed one runs to the end, as in SQLite
            close = sql.find("*/", i + 2)
            i = end if close < 0 else close + 2
        else:
            return False
    return True


def bind(sql: str, parameters: object) -> tuple[list[hrana.Json], dict[str, hrana.Json]]:
    """The parameters as Hrana args, checked and adapted as sqlite3 does, or sqlite3's exception.

    A sequence gives positional args, one per index; a dict gives named args, under each name as the SQL writes it
    (libsql-server binds a named placeholder only by its name).

    A sequence for named placeholders is an error since Python 3.14. Before, sqlite3 warns and binds it by position,
    and so does this, if every placeholder is named: Hrana has no way to send positional and named args together, so
    a mix is refused on every Python.
    """
    is_dict = isinstance(parameters, dict)
    if not is_dict and not hasattr(type(parameters), "__getitem__"):
        raise sqlite3.ProgrammingError("parameters are of unsupported type")
    wanted = placeholders(sql)
    if wanted is None:
        return [], {}  # several statements: the server refuses them before looking at parameters
    adapt = _adapter()
    if is_dict:
        named: dict[str, hrana.Json] = {}
        get: Callable[[Any], Any] = parameters.__getitem__
        for index, name in enumerate(wanted, start=1):
            if name is None:
                raise sqlite3.ProgrammingError(
                    f"Binding {index} has no name, but you supplied a dictionary (which has only names)."
                )
            try:
                value = get(name[1:])
            except KeyError:
                raise sqlite3.ProgrammingError(f"You did not supply a value for binding parameter {name}.") from None
            named[name] = _encode(index, adapt(value))
        return [], named

    supplied = len(parameters)  # ty: ignore[invalid-argument-type]
    if supplied != len(wanted):
        raise sqlite3.ProgrammingError(
            f"Incorrect number of bindings supplied. The current statement uses {len(wanted)}, and there are "
            f"{supplied} supplied."
        )
    args: list[hrana.Json] = []
    by_name: dict[str, hrana.Json] = {}
    bind_by_name = sys.version_info < (3, 14) and all(name is not None and name[0] != "?" for name in wanted)
    for index, name in enumerate(wanted, start=1):
        is_named = name is not None and not name.startswith("?")
        if is_named:
            message = (
                f"Binding {index} ('{name}') is a named parameter, but you supplied a sequence which requires "
                "nameless (qmark) placeholders."
            )
            if not bind_by_name:
                raise sqlite3.ProgrammingError(message)
            warnings.warn(
                f"{message} Starting with Python 3.14 an sqlite3.ProgrammingError will be raised.",
                DeprecationWarning,
                skip_file_prefixes=(_PACKAGE,),
            )
        value = _encode(index, adapt(parameters[index - 1]))  # ty: ignore[not-subscriptable]
        if is_named:
            by_name[name] = value
        else:
            args.append(value)
    return args, by_name


def _adapter() -> Callable[[object], object]:
    """sqlite3's adaptation: a registered adapter for the exact type, else `__conform__`, else the value itself.
    The four base types skip it, unless an adapter was registered for one of them."""
    adapters = sqlite3.adapters
    protocol = sqlite3.PrepareProtocol
    base_adapted = any(kind in _BASE_TYPES for kind, _ in adapters)

    def adapt(value: object) -> object:
        kind = type(value)
        if kind in _BASE_TYPES and not base_adapted:
            return value
        adapter = adapters.get((kind, protocol))
        if adapter is not None:
            return adapter(value)
        conform = getattr(value, "__conform__", None)
        if conform is not None:
            try:
                adapted = conform(protocol)
            except TypeError:  # sqlite3 takes it for "can't adapt", and goes on to refuse the value
                adapted = None
            if adapted is not None:
                return adapted
        return value

    return adapt


def _encode(index: int, value: object) -> hrana.Json:
    if value is None or isinstance(value, int | float | str | bytes | bytearray | memoryview):
        return hrana.encode_value(value)
    try:
        return hrana.encode_value(memoryview(value).tobytes())  # ty: ignore[invalid-argument-type]
    except TypeError as e:
        # memoryview names the type as C does, which is how sqlite3 names it too ('decimal.Decimal', but 'P')
        type_name = str(e).rpartition("not '")[2].rstrip("'") or type(value).__name__
        raise sqlite3.ProgrammingError(
            f"Error binding parameter {index}: type '{type_name}' is not supported"
        ) from None


def _skip_quoted(sql: str, start: int, quote: str) -> int:
    i = start + 1
    while True:
        close = sql.find(quote, i)
        if close < 0:
            return len(sql)
        if sql.startswith(quote * 2, close):  # a doubled quote is the quote itself
            i = close + 2
            continue
        return close + 1


def _skip_name(sql: str, start: int, *, dollar: bool) -> int:
    """The end of a name: SQLite's identifier characters, and for a `$name` also `::` and a `(...)` suffix (TCL)."""
    i, end = start, len(sql)
    while i < end:
        if _is_id_char(sql[i]):
            i += 1
        elif dollar and sql.startswith("::", i):
            i += 2
        elif dollar and sql[i] == "(" and i > start:
            close = sql.find(")", i)
            return end if close < 0 else close + 1
        else:
            break
    return i


def _is_id_char(char: str) -> bool:
    return char.isalnum() or char in "_$" or ord(char) >= 0x80
