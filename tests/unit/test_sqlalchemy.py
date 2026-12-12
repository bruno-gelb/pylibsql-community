"""What the SQLAlchemy dialect sends when it connects, against a fake server (httpx.MockTransport)."""

import json

import httpx
import pytest
from sqlalchemy import create_engine, text


def statements_sent(query: str) -> list[str]:
    """Every SQL text the server sees from a new engine that runs `SELECT 1` on its first connection."""
    sent: list[str] = []

    def answer(request: dict) -> dict:
        if request["type"] == "execute":
            sent.append(request["stmt"]["sql"])
            version = {"type": "text", "value": "3.47.0"}
            result = {"cols": [{"name": "x", "decltype": None}], "rows": [[version]], "affected_row_count": 0}
            return {"type": "execute", "result": {**result, "last_insert_rowid": None}}
        if request["type"] == "describe":
            sent.append(request["sql"])
            result = {"params": [], "cols": [], "is_explain": False, "is_readonly": True}
            return {"type": "describe", "result": result}
        if request["type"] == "get_autocommit":
            return {"type": "get_autocommit", "is_autocommit": True}
        assert request["type"] == "close", f"the fake server doesn't know {request['type']}"
        return {"type": "close"}

    def handler(request: httpx.Request) -> httpx.Response:
        results = [{"type": "ok", "response": answer(item)} for item in json.loads(request.content)["requests"]]
        return httpx.Response(200, json={"baton": "b", "base_url": None, "results": results})

    client = httpx.Client(transport=httpx.MockTransport(handler))
    engine = create_engine(f"sqlite+libsql://db.example.com/{query}", connect_args={"http_client": client})
    with engine.connect() as connection:
        connection.execute(text("SELECT 1"))
    engine.dispose()
    return sent


def pragmas(statements: list[str]) -> list[str]:
    return [sql for sql in statements if "PRAGMA" in sql.upper()]


def test_connecting_turns_foreign_keys_off() -> None:
    sent = statements_sent("")
    assert "SELECT 1" in sent
    assert pragmas(sent) == ["PRAGMA foreign_keys = OFF"]


@pytest.mark.parametrize("query", ["?mode=ro", "?secure=true&mode=ro"])
def test_connecting_with_mode_ro_sends_no_pragma(query: str) -> None:
    """A read-only token may not run them."""
    sent = statements_sent(query)
    assert "SELECT 1" in sent
    assert pragmas(sent) == []
