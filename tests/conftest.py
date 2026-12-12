"""Shared fixtures: the libsql-server the remote tests run against.

The server is found at PYLIBSQL_TEST_URL (default http://127.0.0.1:8080; `docker compose up -d` starts one). If it
can't be reached, remote tests are skipped, unless PYLIBSQL_REQUIRE_SERVER is set (CI sets it), where they fail.

Every remote test gets an empty database: the fixture drops every table, view and trigger and resets
`user_version` before the test.

The few tests about tokens run against a second server, with auth, at PYLIBSQL_TEST_AUTH_URL (default
http://127.0.0.1:8081, `docker compose up -d` starts it too), skipped or failed in the same way.
"""

import os
import sqlite3
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import cast

import httpx
import pytest

import pylibsql
from pylibsql import AnyConnection
from tests.blocking import BlockingConnection

SERVER_URL = os.environ.get("PYLIBSQL_TEST_URL", "http://127.0.0.1:8080").rstrip("/")
AUTH_SERVER_URL = os.environ.get("PYLIBSQL_TEST_AUTH_URL", "http://127.0.0.1:8081").rstrip("/")
REQUIRE_SERVER = bool(os.environ.get("PYLIBSQL_REQUIRE_SERVER"))
WAIT_SECONDS = 30.0

# Not secrets: they open only a throwaway test server started with the public key in compose.yaml. JWTs signed with
# EdDSA, claims {"a": "rw"} and {"a": "ro"}, no expiry; the private key was thrown away. For others, make a new Ed25519
# pair and replace the key in compose.yaml and ci.yml too.
READ_WRITE_TOKEN = (
    "eyJhbGciOiJFZERTQSIsInR5cCI6IkpXVCJ9.eyJhIjoicncifQ."
    "8c_kpiOVjCXRwlmZjcJUkHXbHRShsdlOqBEiKZXPDGuCIq4SDmB4Gl4HxeJc2ezzFHrRoL2FIRMcRR7cJeNgBw"
)
READ_ONLY_TOKEN = (
    "eyJhbGciOiJFZERTQSIsInR5cCI6IkpXVCJ9.eyJhIjoicm8ifQ."
    "hmYjo2sQ0yj1snud1RhbZfWQEEF8tl90VPnMT8vCaOUSl8m6m4bdRDpL13u-GbkEOshcn2tZ7I7_gNIUJvz4AQ"
)


def pipeline(client: httpx.Client, *requests: dict) -> list[dict]:
    """Run Hrana requests on a new stream and close it; raise if any of them failed."""
    body = {"baton": None, "requests": [*requests, {"type": "close"}]}
    response = client.post("/v3/pipeline", json=body)
    response.raise_for_status()
    results = response.json()["results"]
    for result in results:
        if result["type"] != "ok":
            raise AssertionError(f"Hrana request failed: {result['error']}")
    return [result["response"] for result in results[:-1]]


def execute(sql: str) -> dict:
    return {"type": "execute", "stmt": {"sql": sql}}


def _wait_for_server(client: httpx.Client) -> str | None:
    """None once the server answers /health, or why it doesn't."""
    deadline = time.monotonic() + WAIT_SECONDS
    while True:
        try:
            if client.get("/health").status_code == 200:
                return None
            reason = "/health is not 200"
        except httpx.TransportError as error:
            reason = f"{type(error).__name__}: {error}"
        if time.monotonic() > deadline or not REQUIRE_SERVER:
            return reason
        time.sleep(0.5)


def _require_server(client: httpx.Client) -> None:
    reason = _wait_for_server(client)
    if reason is not None:
        message = f"no libsql-server at {client.base_url} ({reason}); start one with `docker compose up -d`"
        if REQUIRE_SERVER:
            pytest.fail(message)
        pytest.skip(message)


@pytest.fixture(scope="session")
def server_client() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=SERVER_URL, timeout=10.0) as client:
        _require_server(client)
        yield client


@pytest.fixture(scope="session")
def auth_server_client() -> Iterator[httpx.Client]:
    headers = {"Authorization": f"Bearer {READ_WRITE_TOKEN}"}
    with httpx.Client(base_url=AUTH_SERVER_URL, headers=headers, timeout=10.0) as client:
        _require_server(client)
        yield client


def empty_database(client: httpx.Client) -> None:
    (schema,) = pipeline(
        client, execute("SELECT type, name FROM sqlite_schema WHERE type IN ('table', 'view', 'trigger')")
    )
    rows = schema["result"]["rows"]
    # tables last, so their triggers and the views over them go first; shadow tables of virtual tables vanish with
    # them, hence IF EXISTS
    order = {"trigger": 0, "view": 1, "table": 2}
    objects = sorted(((kind["value"], name["value"]) for kind, name in rows), key=lambda item: order[item[0]])
    drops = [
        execute(f'DROP {kind.upper()} IF EXISTS "{name.replace('"', '""')}"')
        for kind, name in objects
        if not name.startswith("sqlite_")
    ]
    # sqlite_sequence (AUTOINCREMENT's counters) can't be dropped, only emptied
    if ("table", "sqlite_sequence") in objects:
        drops.append(execute("DELETE FROM sqlite_sequence"))
    pipeline(client, execute("PRAGMA foreign_keys = OFF"), *drops)
    # a hosted libSQL service may refuse to set user_version (and keep it at 0): not an error here
    body = {"baton": None, "requests": [execute("PRAGMA user_version = 0"), {"type": "close"}]}
    client.post("/v3/pipeline", json=body).raise_for_status()


@pytest.fixture
def server_url(server_client: httpx.Client) -> str:
    """The URL of an empty libsql-server database."""
    empty_database(server_client)
    return SERVER_URL


@pytest.fixture
def auth_server_url(auth_server_client: httpx.Client) -> str:
    """The URL of an empty database on the server with auth: connect with READ_WRITE_TOKEN or READ_ONLY_TOKEN."""
    empty_database(auth_server_client)
    return AUTH_SERVER_URL


# --- the backends every conformance test runs on ---------------------------------------------------------------------

BACKENDS = ["sqlite3", "local", "remote", "async"]
"""stdlib sqlite3 on a file (the reference), pylibsql on a file (which must hand back stdlib sqlite3), pylibsql on
libsql-server (which must behave like the reference), and the same through `aconnect()`."""


@pytest.fixture(params=BACKENDS)
def api(request: pytest.FixtureRequest) -> str:
    blocking_only = request.node.get_closest_marker("blocking_only")
    if blocking_only is not None and request.param == "async":
        pytest.skip(*blocking_only.args)
    return request.param


@pytest.fixture
def backend(api: str) -> str:
    """What a test may expect a difference by: the async API differs where the server does, nowhere else."""
    return "remote" if api == "async" else api


@pytest.fixture
def connect(
    api: str, backend: str, request: pytest.FixtureRequest, tmp_path: Path
) -> Iterator[Callable[..., AnyConnection]]:
    """Opens connections to one fresh, empty database of the backend under test; closes them after the test."""
    opened: list[AnyConnection] = []
    database: str | Path
    if backend == "remote":
        database = request.getfixturevalue("server_url")
    else:
        database = tmp_path / "test.db"

    def open_connection(*, read_only: bool = False, **kwargs: object) -> AnyConnection:
        """`read_only=True` opens it with mode=ro: a `file:` URI for a file, a URL parameter for the server."""
        target: str | Path = database
        if read_only and backend == "remote":
            target = f"{database}?mode=ro"
        elif read_only:
            target = f"file:{database}?mode=ro"
            kwargs["uri"] = True
        if api == "async":
            kwargs.pop("timeout", None)  # a server ignores it, so aconnect() doesn't have it
            blocking = BlockingConnection(str(target), **kwargs)
            request.addfinalizer(blocking.shut_down)
            return cast(AnyConnection, blocking)
        if backend == "sqlite3":
            connection: AnyConnection = sqlite3.connect(target, **kwargs)  # ty: ignore[no-matching-overload]
        else:
            connection = pylibsql.connect(target, **kwargs)  # ty: ignore[invalid-argument-type]
        opened.append(connection)
        return connection

    yield open_connection
    for connection in opened:
        connection.close()


@pytest.fixture
def db(connect: Callable[..., AnyConnection]) -> AnyConnection:
    """A connection in autocommit mode, the way code that runs its own `BEGIN IMMEDIATE` opens one."""
    return connect(autocommit=True)
