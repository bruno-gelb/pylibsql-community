"""One Hrana stream per connection: what makes interactive transactions work over stateless HTTP.

A stream is one SQLite connection on the server. Every request names it with the baton the previous response
returned, so `BEGIN IMMEDIATE` in one call and `COMMIT` in a later one run on the same server connection. Requests
on a stream must not overlap: a lock serializes them.

Each pipeline ends with `get_autocommit`, so the stream always knows exactly whether a transaction is open, without
parsing SQL and without an extra round trip.

The server closes a stream that sat idle (libsql-server: after 10 s). Outside a transaction that is invisible: the
next call opens a new stream and first replays the connection's session settings (connection-scoped PRAGMAs such as
`foreign_keys`), so they never silently fall back to the server's defaults. Inside a transaction it can't be hidden:
the server rolled the transaction back, and the call raises StreamExpiredError. TEMP tables and other per-connection
state that isn't a session setting do not survive a new stream.
"""

import re
import sqlite3
import threading
import time
from collections.abc import Sequence
from typing import NamedTuple

from pylibsql import _errors as errors
from pylibsql import _hrana as hrana
from pylibsql._steps import Steps, arun, run
from pylibsql._transport import AsyncTransport, Transport
from pylibsql._url import follow_base_url

IDLE_LIMIT = 8.0
"""Seconds after which a stream is presumed expired (libsql-server keeps one 10 s): outside a transaction the next
call starts a new stream instead of spending a round trip on a STREAM_EXPIRED error. The server's answer still decides:
an expiry it reports earlier is handled too."""

SESSION_PRAGMAS = frozenset(
    {
        "automatic_index",
        "cache_size",
        "case_sensitive_like",
        "cell_size_check",
        "foreign_keys",
        "ignore_check_constraints",
        "legacy_alter_table",
        "query_only",
        "recursive_triggers",
        "reverse_unordered_selects",
        "temp_store",
        "trusted_schema",
    }
)
"""PRAGMAs whose setting belongs to the connection, not the database, and so must be replayed on a new stream.
libsql-server 0.24 accepts only `foreign_keys` of these (and refuses to set the others), but a setting the server
accepted is always replayed."""

_PRAGMA_ASSIGNMENT = re.compile(
    r"""\A\s*PRAGMA\s+(?:main\s*\.\s*)?(?P<name>\w+)\s*(?:=\s*(?P<value>[^;()]+?)|\(\s*(?P<arg>[^;()]+?)\s*\))\s*;?\s*\Z""",
    re.IGNORECASE,
)


def session_pragma(sql: str) -> tuple[str, str] | None:
    """`(name, statement)` if `sql` sets a connection-scoped PRAGMA, the statement normalized for replay."""
    match = _PRAGMA_ASSIGNMENT.match(sql)
    if match is None:
        return None
    name = match["name"].lower()
    if name not in SESSION_PRAGMAS:
        return None
    value = match["value"] if match["value"] is not None else match["arg"]
    return name, f"PRAGMA {name} = {value.strip()}"


class Call(NamedTuple):
    """One pipeline to send: the arguments of `Transport.pipeline`."""

    url: str
    baton: str | None
    requests: Sequence[hrana.Json]


type StreamSteps[Result] = Steps[Call, hrana.PipelineResponse, Result]


class BaseStream:
    """What `Stream` and `AsyncStream` share: all of it but sending the pipelines."""

    def __init__(self, url: str, *, idle_limit: float = IDLE_LIMIT) -> None:
        self._origin_url = url
        self._url = url
        self._baton: str | None = None
        self._last_used = 0.0
        self._idle_limit = idle_limit
        self._in_transaction = False
        self._session: dict[str, str] = {}
        self._closed = False

    @property
    def in_transaction(self) -> bool:
        """Whether the server has a transaction open on this stream, as of the last call."""
        return self._in_transaction

    @property
    def closed(self) -> bool:
        return self._closed

    def _run_steps(self, requests: Sequence[hrana.Json], *, session: bool) -> StreamSteps[list[hrana.StreamResult]]:
        """Run `requests` on the stream, in order, and return their results (an `hrana.Error` for each that failed).

        `session=False`: the requests run inside a transaction the same pipeline opens, so a PRAGMA among them is
        not a session setting to replay.

        Raises for what fails the whole call: the server can't be reached or the connection broke
        (ConnectionLostError), the stream expired inside a transaction (StreamExpiredError), or an HTTP error. The
        stream is then dropped and the transaction, if any, is gone; the next call starts a new stream.
        """
        if self._closed:
            raise sqlite3.ProgrammingError("Cannot operate on a closed database.")
        if self._baton is not None and not self._in_transaction and self._idle_for() > self._idle_limit:
            self._drop()
        while True:
            expired_outside_transaction = self._baton is not None and not self._in_transaction
            try:
                return (yield from self._pipeline_steps(requests, session=session))
            except errors.StreamExpiredError:
                self._drop()
                if not expired_outside_transaction:
                    raise
                # nothing was lost: once more on a new stream, with the session replayed
            except sqlite3.Error:
                self._drop()
                raise
            except BaseException as error:
                # interrupted while waiting for the answer (a cancelled task, Ctrl+C): the baton that names the stream
                # now was in that answer. The server rolls the stream back when the HTTP connection closes.
                if not isinstance(error, Exception):
                    self._drop()
                raise

    def _close_steps(self) -> StreamSteps[None]:
        if self._closed:
            return
        self._closed = True
        baton, url = self._baton, self._url
        self._drop()
        if baton is not None:
            try:
                yield Call(url, baton, [hrana.close_request()])
            except sqlite3.Error:
                pass

    def _pipeline_steps(
        self, requests: Sequence[hrana.Json], *, session: bool
    ) -> StreamSteps[list[hrana.StreamResult]]:
        replay = []
        if self._baton is None:  # a new stream: restore the session first
            replay = [hrana.execute_request(hrana.stmt(sql, want_rows=False)) for sql in self._session.values()]
        response = yield Call(self._url, self._baton, [*replay, *requests, hrana.get_autocommit_request()])
        self._last_used = time.monotonic()
        if len(response.results) != len(replay) + len(requests) + 1:
            self._drop()
            raise sqlite3.InterfaceError(
                f"the server answered {len(response.results)} results to {len(replay) + len(requests) + 1} requests"
            )

        self._baton = response.baton
        self._url = follow_base_url(self._url, response.base_url) if response.baton else self._origin_url

        for result in response.results[: len(replay)]:
            if isinstance(result, hrana.Error):
                self._drop()
                raise errors.annotate(
                    sqlite3.OperationalError(f"could not restore a session setting on a new stream: {result.message}"),
                    hrana_code=result.code,
                )

        was_in_transaction = self._in_transaction
        autocommit = response.results[-1]
        self._in_transaction = isinstance(autocommit, dict) and autocommit.get("is_autocommit") is False
        if response.baton is None:
            self._in_transaction = False  # the server closed the stream

        results = response.results[len(replay) : -1]
        if session and not was_in_transaction:
            self._remember_session_pragmas(requests, results)
        return results

    def _remember_session_pragmas(self, requests: Sequence[hrana.Json], results: Sequence[hrana.StreamResult]) -> None:
        """Note the connection-scoped PRAGMAs set by `requests` that succeeded. Only outside a transaction: inside one
        `foreign_keys` is a no-op in SQLite, and replaying it would change what the connection does."""
        for request, result in zip(requests, results, strict=True):
            if request.get("type") != "execute" or isinstance(result, hrana.Error):
                continue
            sql = request["stmt"].get("sql")
            if sql and (setting := session_pragma(sql)) is not None:
                name, statement = setting
                self._session[name] = statement

    def _drop(self) -> None:
        """Forget the stream: the next call opens a new one at the original URL."""
        self._baton = None
        self._url = self._origin_url
        self._in_transaction = False

    def _idle_for(self) -> float:
        return time.monotonic() - self._last_used


class Stream(BaseStream):
    """The stream of one connection. Thread-safe: concurrent calls run one after another."""

    def __init__(self, transport: Transport, url: str, *, idle_limit: float = IDLE_LIMIT) -> None:
        super().__init__(url, idle_limit=idle_limit)
        self._transport = transport
        self._lock = threading.Lock()

    def remember(self, name: str, statement: str) -> None:
        """Replay `statement` on every new stream from now on (the latest one per `name` wins)."""
        with self._lock:
            self._session[name] = statement

    def run(self, requests: Sequence[hrana.Json], *, session: bool = True) -> list[hrana.StreamResult]:
        """See `BaseStream._run_steps`."""
        with self._lock:
            return run(self._run_steps(requests, session=session), self._send)

    def close(self) -> None:
        """Close the stream on the server, best effort: if that fails, the server expires it anyway."""
        with self._lock:
            run(self._close_steps(), self._send)

    def _send(self, call: Call) -> hrana.PipelineResponse:
        return self._transport.pipeline(*call)


class AsyncStream(BaseStream):
    """The stream of one async connection, which makes sure that calls don't overlap (see `AsyncConnection`)."""

    def __init__(self, transport: AsyncTransport, url: str, *, idle_limit: float = IDLE_LIMIT) -> None:
        super().__init__(url, idle_limit=idle_limit)
        self._transport = transport

    async def run(self, requests: Sequence[hrana.Json], *, session: bool = True) -> list[hrana.StreamResult]:
        """See `BaseStream._run_steps`. If the task is cancelled meanwhile, the stream is dropped too."""
        return await arun(self._run_steps(requests, session=session), self._send)

    async def close(self) -> None:
        """Close the stream on the server, best effort: if that fails, the server expires it anyway."""
        await arun(self._close_steps(), self._send)

    async def _send(self, call: Call) -> hrana.PipelineResponse:
        return await self._transport.pipeline(*call)
