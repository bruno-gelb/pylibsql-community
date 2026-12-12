"""The Hrana 3 protocol in its JSON encoding: values, statements, batches and results. No I/O here.

The spec: https://github.com/tursodatabase/libsql/blob/main/docs/HRANA_3_SPEC.md

Wire structures stay plain dicts (they go straight into the JSON body); what comes back is decoded into the small
dataclasses below, with values already turned into Python objects.
"""

from __future__ import annotations

import base64
import math
import sqlite3
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

type Json = dict[str, Any]
type Value = int | float | str | bytes | None

INT64_MIN = -(2**63)
INT64_MAX = 2**63 - 1

_NULL: Json = {"type": "null"}

_INFINITE_FLOAT = (
    "infinite floats can't be sent to or read from a libSQL server: the Hrana JSON encoding has no way to carry them"
)


def encode_value(value: object) -> Json:
    """A Python value as a Hrana `Value`.

    Takes what SQLite stores natively, like sqlite3 does before adapters: None, int (bool included), float, str and
    bytes-like objects. Anything else raises TypeError; adapting other types is the cursor's job.
    """
    if value is None:
        return _NULL
    if isinstance(value, int):
        if not INT64_MIN <= value <= INT64_MAX:
            raise OverflowError("Python int too large to convert to SQLite INTEGER")
        return {"type": "integer", "value": str(int(value))}
    if isinstance(value, float):
        if math.isnan(value):
            return _NULL  # SQLite stores a bound NaN as NULL
        if math.isinf(value):
            raise sqlite3.DataError(_INFINITE_FLOAT)
        return {"type": "float", "value": float(value)}
    if isinstance(value, str):
        value.encode()  # a lone surrogate raises UnicodeEncodeError, as in sqlite3
        return {"type": "text", "value": str(value)}
    if isinstance(value, bytes | bytearray | memoryview):
        return {"type": "blob", "base64": base64.b64encode(value).decode("ascii")}
    raise TypeError(f"type '{type(value).__name__}' is not supported")


def decode_value(value: Json) -> Value:
    """A Hrana `Value` as a Python object: integers come as strings, blobs as (unpadded) base64."""
    match value["type"]:
        case "null":
            return None
        case "integer":
            return int(value["value"])
        case "float":
            number = value["value"]
            if number is None:  # what the server sends for an infinite float
                raise sqlite3.DataError(_INFINITE_FLOAT)
            return float(number)
        case "text":
            return value["value"]
        case "blob":
            encoded = value.get("base64") or ""
            return base64.b64decode(encoded + "=" * (-len(encoded) % 4), validate=True)
        case other:
            raise sqlite3.InterfaceError(f"unknown Hrana value type: {other!r}")


def stmt(
    sql: str,
    args: Sequence[Json] = (),
    named_args: Mapping[str, Json] | None = None,
    *,
    want_rows: bool = True,
) -> Json:
    """A Hrana `Stmt` from already encoded values. Named argument keys keep their prefix (`:`, `@`, `$`)."""
    result: Json = {"sql": sql, "want_rows": want_rows}
    if args:
        result["args"] = list(args)
    if named_args:
        result["named_args"] = [{"name": name, "value": value} for name, value in named_args.items()]
    return result


def execute_request(statement: Json) -> Json:
    return {"type": "execute", "stmt": statement}


def batch_request(steps: Sequence[Json]) -> Json:
    """A `batch` request; build each step with `step()`."""
    return {"type": "batch", "batch": {"steps": list(steps)}}


def step(statement: Json, condition: Json | None = None) -> Json:
    return {"stmt": statement, "condition": condition}


def sequence_request(sql: str) -> Json:
    return {"type": "sequence", "sql": sql}


def describe_request(sql: str) -> Json:
    """Ask how the server parses a statement: its parameters, columns and whether it is read-only."""
    return {"type": "describe", "sql": sql}


def get_autocommit_request() -> Json:
    return {"type": "get_autocommit"}


def close_request() -> Json:
    return {"type": "close"}


# batch step conditions
def ok(step_index: int) -> Json:
    return {"type": "ok", "step": step_index}


def error(step_index: int) -> Json:
    return {"type": "error", "step": step_index}


def not_(condition: Json) -> Json:
    return {"type": "not", "cond": condition}


def and_(*conditions: Json) -> Json:
    return {"type": "and", "conds": list(conditions)}


def or_(*conditions: Json) -> Json:
    return {"type": "or", "conds": list(conditions)}


def is_autocommit() -> Json:
    return {"type": "is_autocommit"}


@dataclass(frozen=True, slots=True)
class Error:
    """An error the server reported. `code` is not standardized: libsql-server sends SQLite's primary code
    (`SQLITE_CONSTRAINT`) or its own (`SQL_PARSE_ERROR`, `TRANSACTION_TIMEOUT`, `STREAM_EXPIRED`, ...)."""

    message: str
    code: str | None

    @classmethod
    def decode(cls, value: Json) -> Error:
        return cls(message=value.get("message") or "", code=value.get("code"))


@dataclass(frozen=True, slots=True)
class Column:
    name: str | None
    decltype: str | None


@dataclass(frozen=True, slots=True)
class StmtResult:
    columns: tuple[Column, ...]
    rows: list[tuple[Value, ...]]
    affected_row_count: int
    last_insert_rowid: int | None

    @classmethod
    def decode(cls, value: Json) -> StmtResult:
        rowid = value.get("last_insert_rowid")
        return cls(
            columns=tuple(Column(col.get("name"), col.get("decltype")) for col in value.get("cols", ())),
            rows=[tuple(decode_value(cell) for cell in row) for row in value.get("rows", ())],
            affected_row_count=int(value.get("affected_row_count") or 0),
            last_insert_rowid=None if rowid is None else int(rowid),
        )


@dataclass(frozen=True, slots=True)
class BatchResult:
    """Per step: a result if it ran and succeeded, an error if it ran and failed, both None if it was skipped."""

    step_results: list[StmtResult | None]
    step_errors: list[Error | None]

    @classmethod
    def decode(cls, value: Json) -> BatchResult:
        return cls(
            step_results=[None if r is None else StmtResult.decode(r) for r in value.get("step_results", ())],
            step_errors=[None if e is None else Error.decode(e) for e in value.get("step_errors", ())],
        )


type StreamResult = Json | Error
"""The `response` of a request that succeeded, or the error it failed with."""


@dataclass(frozen=True, slots=True)
class PipelineResponse:
    baton: str | None
    base_url: str | None
    results: list[StreamResult]

    @classmethod
    def decode(cls, value: Json) -> PipelineResponse:
        results: list[StreamResult] = []
        for result in value.get("results", ()):
            match result.get("type"):
                case "ok":
                    results.append(result["response"])
                case "error":
                    results.append(Error.decode(result["error"]))
                case other:
                    raise sqlite3.InterfaceError(f"unknown Hrana stream result type: {other!r}")
        return cls(baton=value.get("baton"), base_url=value.get("base_url"), results=results)


def pipeline_body(baton: str | None, requests: Sequence[Json]) -> Json:
    return {"baton": baton, "requests": list(requests)}
