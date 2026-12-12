"""The async API made to look like sqlite3's, so that the conformance tests run on it as they are: each call runs its
coroutine to the end on a loop of the connection's own, and what is a method on the async side (`set_autocommit()`,
`total_changes()`) is an attribute again."""

import asyncio
import inspect
from collections.abc import Callable
from typing import Any, Self

import pylibsql
from pylibsql import AsyncCursor


class _Blocking:
    """Passes everything on to `_target`, and waits for what comes back if it is a coroutine."""

    _target: Any
    _runner: asyncio.Runner

    def __getattr__(self, name: str) -> Any:
        value = getattr(self._target, name)
        return self._blocking(value) if callable(value) and not isinstance(value, type) else value

    def _blocking(self, function: Callable[..., Any]) -> Callable[..., Any]:
        def call(*args: object, **kwargs: object) -> Any:
            result = function(*args, **kwargs)
            return self._wrap(self._runner.run(result) if inspect.iscoroutine(result) else result)

        return call

    def _wrap(self, result: object) -> Any:
        return result


class BlockingCursor(_Blocking):
    def __init__(self, connection: "BlockingConnection", cursor: AsyncCursor) -> None:
        self.__dict__.update(connection=connection, _target=cursor, _runner=connection._runner)

    def __setattr__(self, name: str, value: object) -> None:
        setattr(self._target, name, value)

    def _wrap(self, result: object) -> Any:
        return self if result is self._target else result

    def __iter__(self) -> "BlockingCursor":
        return self

    def __next__(self) -> Any:
        try:
            return self._runner.run(anext(self._target))
        except StopAsyncIteration:
            raise StopIteration from None


class BlockingConnection(_Blocking):
    def __init__(self, database: str, **kwargs: Any) -> None:
        runner = asyncio.Runner()
        try:
            target = runner.run(pylibsql.aconnect(database, **kwargs))
        except BaseException:
            runner.close()
            raise
        self.__dict__.update(_target=target, _runner=runner)

    def __setattr__(self, name: str, value: Any) -> None:
        if name in ("autocommit", "isolation_level"):
            self._runner.run(getattr(self._target, f"set_{name}")(value))
        else:
            setattr(self._target, name, value)

    @property
    def total_changes(self) -> int:
        return self._runner.run(self._target.total_changes())

    def _wrap(self, result: object) -> Any:
        return BlockingCursor(self, result) if isinstance(result, AsyncCursor) else result

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exception: object) -> bool:
        return self._runner.run(self._target.__aexit__(*exception))

    def shut_down(self) -> None:
        """The end of the test: close the connection, then the loop."""
        self._runner.run(self._target.close())
        self._runner.close()
