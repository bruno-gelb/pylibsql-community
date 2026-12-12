"""Sending Hrana pipelines to the server: over HTTP, with httpx.

httpx does its socket I/O in Python, which releases the GIL while it waits: other threads keep running while one
waits for the server. Every request has a timeout, so a dead server or a dropped connection ends in
`ConnectionLostError`, never in a hang.

Retries: a request is sent again only when it provably never left (no connection could be made). Once it may have
reached the server it is never resent, because the statement may have run: that is `ConnectionLostError`, and the
caller decides.
"""

import asyncio
import atexit
import json
import os
import sqlite3
import threading
import time
from collections.abc import AsyncGenerator, Sequence
from typing import Protocol
from urllib.parse import urlsplit

import httpx

from pylibsql import _errors as errors
from pylibsql import _hrana as hrana

DEFAULT_TIMEOUT = httpx.Timeout(connect=5.0, read=30.0, write=30.0, pool=5.0)
"""Read is the longest: a statement may wait on the server for another connection's write lock (up to its 5 s
transaction timeout) before it even starts."""

_CONNECT_ATTEMPTS = 2
_CONNECT_RETRY_DELAY = 0.25
_ERROR_BODY_LIMIT = 500

_NOT_SENT = (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout)
"""The errors of a request that never left: no connection could be made, or none was free."""

_LIMITS = httpx.Limits(max_connections=100, max_keepalive_connections=20, keepalive_expiry=5.0)


class Transport(Protocol):
    """How a stream reaches the server. HTTP only for now; a WebSocket transport would be a second implementation."""

    def pipeline(self, url: str, baton: str | None, requests: Sequence[hrana.Json]) -> hrana.PipelineResponse:
        """Run `requests` on the stream `baton` names (a new one if None) at the database `url`."""
        ...

    def close(self) -> None: ...


class AsyncTransport(Protocol):
    """`Transport` for the async API."""

    async def pipeline(self, url: str, baton: str | None, requests: Sequence[hrana.Json]) -> hrana.PipelineResponse: ...


class _BaseHttpTransport:
    """The request and the timeouts, the same for both kinds of httpx client."""

    def __init__(self, *, auth_token: str | None = None, timeout: float | httpx.Timeout | None = None) -> None:
        self._timeout = DEFAULT_TIMEOUT if timeout is None else httpx.Timeout(timeout)
        self._headers = {"Content-Type": "application/json", "User-Agent": _user_agent()}
        if auth_token:
            self._headers["Authorization"] = f"Bearer {auth_token}"


class HttpTransport(_BaseHttpTransport):
    """Hrana over HTTP: `POST {url}/v3/pipeline`.

    Connections are pooled and kept alive in one httpx client shared by the whole process (thread-safe), unless a
    client is passed in, which is then used as is and left open: the caller owns it.
    """

    def __init__(
        self,
        *,
        auth_token: str | None = None,
        timeout: float | httpx.Timeout | None = None,
        client: httpx.Client | None = None,
    ) -> None:
        super().__init__(auth_token=auth_token, timeout=timeout)
        self._client = client

    def pipeline(self, url: str, baton: str | None, requests: Sequence[hrana.Json]) -> hrana.PipelineResponse:
        response = self._post(f"{url}/v3/pipeline", _body(baton, requests))
        return _decode(response, url)

    def close(self) -> None:
        """Nothing to release: the shared client outlives connections, and a passed-in one belongs to the caller."""

    def _post(self, url: str, body: bytes) -> httpx.Response:
        client = self._client or shared_client()
        for attempt in range(1, _CONNECT_ATTEMPTS + 1):
            try:
                return client.post(url, content=body, headers=self._headers, timeout=self._timeout)
            except _NOT_SENT as error:  # safe to try again
                if attempt == _CONNECT_ATTEMPTS:
                    raise _lost(error, url) from error
                time.sleep(_CONNECT_RETRY_DELAY)
            except httpx.TransportError as error:
                raise _lost(error, url) from error
        raise AssertionError("unreachable")


class AsyncHttpTransport(_BaseHttpTransport):
    """`HttpTransport` on an `httpx.AsyncClient`: one shared by everything on the same event loop, or one passed in,
    which the caller owns."""

    def __init__(
        self,
        *,
        auth_token: str | None = None,
        timeout: float | httpx.Timeout | None = None,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        super().__init__(auth_token=auth_token, timeout=timeout)
        self._client = client

    async def pipeline(self, url: str, baton: str | None, requests: Sequence[hrana.Json]) -> hrana.PipelineResponse:
        response = await self._post(f"{url}/v3/pipeline", _body(baton, requests))
        return _decode(response, url)

    async def _post(self, url: str, body: bytes) -> httpx.Response:
        client = self._client or await shared_async_client()
        for attempt in range(1, _CONNECT_ATTEMPTS + 1):
            try:
                return await client.post(url, content=body, headers=self._headers, timeout=self._timeout)
            except _NOT_SENT as error:  # safe to try again
                if attempt == _CONNECT_ATTEMPTS:
                    raise _lost(error, url) from error
                await asyncio.sleep(_CONNECT_RETRY_DELAY)
            except httpx.TransportError as error:
                raise _lost(error, url) from error
        raise AssertionError("unreachable")


def _body(baton: str | None, requests: Sequence[hrana.Json]) -> bytes:
    # allow_nan=False: NaN and infinity are not JSON, and the server rejects them; the codec never produces them
    return json.dumps(hrana.pipeline_body(baton, requests), allow_nan=False, separators=(",", ":")).encode()


def _decode(response: httpx.Response, url: str) -> hrana.PipelineResponse:
    if response.status_code == 200:
        try:
            return hrana.PipelineResponse.decode(response.json())
        except (ValueError, KeyError, TypeError, AttributeError) as error:
            raise sqlite3.InterfaceError(
                f"unexpected response from {_origin(url)}: {_snippet(response.text)!r}"
            ) from error

    status = response.status_code
    reported = _hrana_error(response)
    if status in (401, 403):
        detail = reported.message if reported else _snippet(response.text)
        message = f"authentication failed at {_origin(url)} (HTTP {status}): {detail or 'check the auth token'}"
        raise errors.annotate(sqlite3.OperationalError(message), http_status=status)
    if reported is not None:
        raise errors.from_hrana(reported, http_status=status)
    if status == 404:
        message = f"{_origin(url)} does not speak Hrana 3 over HTTP: POST /v3/pipeline returned 404"
        raise errors.annotate(sqlite3.OperationalError(message), http_status=status)
    message = f"HTTP {status} from {_origin(url)}: {_snippet(response.text) or response.reason_phrase}"
    raise errors.annotate(sqlite3.OperationalError(message), http_status=status)


def _hrana_error(response: httpx.Response) -> hrana.Error | None:
    """The Hrana `Error` in an error response's body, if that's what it is; proxies may send text or HTML."""
    if "json" not in response.headers.get("content-type", ""):
        return None
    try:
        body = response.json()
    except ValueError:
        return None
    if not isinstance(body, dict) or not isinstance(body.get("message"), str):
        return None
    return hrana.Error.decode(body)


def _lost(error: httpx.TransportError, url: str) -> errors.ConnectionLostError:
    if isinstance(error, _NOT_SENT):
        return errors.ConnectionLostError(f"could not connect to {_origin(url)}: {_describe(error)}")
    if isinstance(error, httpx.TimeoutException):
        what = f"no answer from {_origin(url)} in time ({_describe(error)})"
    else:
        what = f"the connection to {_origin(url)} broke ({_describe(error)})"
    return errors.ConnectionLostError(f"{what}; the statement may or may not have run on the server")


def _describe(error: Exception) -> str:
    text = str(error)
    return f"{type(error).__name__}: {text}" if text else type(error).__name__


def _snippet(text: str) -> str:
    text = " ".join(text.split())
    return text if len(text) <= _ERROR_BODY_LIMIT else text[:_ERROR_BODY_LIMIT] + "…"


def _origin(url: str) -> str:
    parts = urlsplit(url)
    return f"{parts.scheme}://{parts.netloc}"


def _user_agent() -> str:
    from pylibsql import __version__

    return f"pylibsql/{__version__}"


# The process-wide client. Created on first use; dropped in a forked child, whose copies of the parent's sockets
# must not be used (a server preloading the app before forking workers would otherwise share connections).
_shared: httpx.Client | None = None
_shared_lock = threading.Lock()


def shared_client() -> httpx.Client:
    global _shared
    client = _shared
    if client is None:
        with _shared_lock:
            client = _shared
            if client is None:
                client = _shared = httpx.Client(limits=_LIMITS, timeout=DEFAULT_TIMEOUT)
    return client


# The async clients, one per event loop: the sockets of an httpx.AsyncClient belong to the loop that opened them. Each
# is held by an async generator, which asyncio.run() (like every asyncio.Runner) closes before it closes the loop, so
# the client is closed while it still can be.
_async_shared: dict[asyncio.AbstractEventLoop, tuple[httpx.AsyncClient, AsyncGenerator[httpx.AsyncClient]]] = {}


async def shared_async_client() -> httpx.AsyncClient:
    loop = asyncio.get_running_loop()
    held = _async_shared.get(loop)
    if held is None:
        with _shared_lock:
            for other in list(_async_shared):
                if other.is_closed():  # without closing its async generators
                    del _async_shared[other]
        holder = _hold_async_client(loop)
        # doesn't suspend, so no other task of this loop makes a second client meanwhile
        held = _async_shared[loop] = (await anext(holder), holder)
    return held[0]


async def _hold_async_client(loop: asyncio.AbstractEventLoop) -> AsyncGenerator[httpx.AsyncClient]:
    client = httpx.AsyncClient(limits=_LIMITS, timeout=DEFAULT_TIMEOUT)
    try:
        yield client
    finally:
        _async_shared.pop(loop, None)
        await client.aclose()


def _forget_shared_client() -> None:
    global _shared, _shared_lock
    _shared = None
    _shared_lock = threading.Lock()


def _close_shared_client() -> None:
    client = _shared
    if client is not None:
        client.close()


os.register_at_fork(after_in_child=_forget_shared_client)
atexit.register(_close_shared_client)
