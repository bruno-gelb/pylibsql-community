"""One implementation of the driver's logic for both APIs, the blocking one and the async one.

What a call does between requests (which BEGIN to send, when to replay a session setting, what an answer means) is the
same in both; only waiting for the server differs. So the logic is written as generators, "steps", that do no I/O:
they yield what they need to ask, get the answer sent in (or the exception it raised thrown in), and return the call's
result. `run` carries steps out with a plain function, `arun` with a coroutine one.
"""

from collections.abc import Awaitable, Callable, Generator

type Steps[Ask, Answer, Result] = Generator[Ask, Answer, Result]


def run[Ask, Answer, Result](steps: Steps[Ask, Answer, Result], ask: Callable[[Ask], Answer]) -> Result:
    try:
        question = next(steps)
        while True:
            try:
                answer = ask(question)
            except BaseException as error:  # noqa: BLE001 (the steps decide: they clean up, and raise it again)
                question = steps.throw(error)
            else:
                question = steps.send(answer)
    except StopIteration as done:
        return done.value


async def arun[Ask, Answer, Result](
    steps: Steps[Ask, Answer, Result], ask: Callable[[Ask], Awaitable[Answer]]
) -> Result:
    """`BaseException` matters here: a cancelled task gets `asyncio.CancelledError` in the middle of a request."""
    try:
        question = next(steps)
        while True:
            try:
                answer = await ask(question)
            except BaseException as error:  # noqa: BLE001 (as above)
                question = steps.throw(error)
            else:
                question = steps.send(answer)
    except StopIteration as done:
        return done.value
