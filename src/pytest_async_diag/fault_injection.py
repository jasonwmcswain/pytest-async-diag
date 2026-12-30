from __future__ import annotations

import asyncio
import inspect
from collections.abc import Callable, Coroutine, Generator
from dataclasses import dataclass, field
from typing import Any, Generic, TypeVar

from pytest_async_diag.tracker import AsyncLifecycleTracker

T = TypeVar("T")


class _AwaitSingle:
    """Forwards a single yielded coroutine protocol object up to the running Task."""

    __slots__ = ("_obj",)

    def __init__(self, obj: Any) -> None:
        self._obj = obj

    def __await__(self) -> Generator[Any, Any, Any]:
        return (yield self._obj)


@dataclass
class CancellationReport(Generic[T]):
    """Summary returned by `AsyncDiagController.assert_cancellation_safe`."""

    checkpoints_tested: int = 0
    cancelled_cleanly: int = 0
    swallowed_at_steps: list[int] = field(default_factory=list)
    leaked_tasks_at_steps: dict[int, list[str]] = field(default_factory=dict)
    invariant_errors: dict[int, BaseException] = field(default_factory=dict)
    completed_result: T | None = None


async def _drive_and_cancel_at(
    coro: Coroutine[Any, Any, T],
    cancel_step: int,
) -> tuple[bool, bool, T | None]:
    """Drive `coro` step-by-step and inject `CancelledError` at `cancel_step`.

    Returns `(reached_step, cancelled_out, result)`.
    """
    step = 0
    reached_step = False
    send_val: Any = None
    exc_to_throw: BaseException | None = None

    try:
        while True:
            if exc_to_throw is not None:
                yielded = coro.throw(exc_to_throw)
                exc_to_throw = None
            else:
                yielded = coro.send(send_val)

            step += 1
            if step == cancel_step:
                reached_step = True
                if isinstance(yielded, asyncio.Future):
                    if getattr(yielded, "_asyncio_future_blocking", False):
                        yielded._asyncio_future_blocking = False
                    if not yielded.done():
                        yielded.cancel()
                exc_to_throw = asyncio.CancelledError(
                    f"pytest-async-diag injected cancellation at await checkpoint #{step}"
                )
                continue

            try:
                send_val = await _AwaitSingle(yielded)
            except BaseException as err:
                exc_to_throw = err
    except StopIteration as stop:
        return reached_step, False, stop.value
    except asyncio.CancelledError:
        return reached_step, True, None


class AsyncDiagController:
    """User-facing fixture (`async_diag`) for cancellation safety and runtime controls."""

    def __init__(self, nodeid: str, tracker: AsyncLifecycleTracker) -> None:
        self._nodeid = nodeid
        self._tracker = tracker

    def allow_leaked_tasks(self) -> None:
        """Opt this test out of leaked-task checks dynamically."""
        self._tracker.allow_leaked_tasks_for(self._nodeid)

    def allow_unclosed_resources(self) -> None:
        """Opt this test out of unclosed transport/client/socket checks dynamically."""
        self._tracker.allow_unclosed_resources_for(self._nodeid)

    async def assert_cancellation_safe(
        self,
        coro_factory: Callable[[], Coroutine[Any, Any, T]],
        *,
        invariant: Callable[[], Any] | None = None,
        max_steps: int = 100,
        allow_swallow: bool = False,
    ) -> CancellationReport[T]:
        """
        Exhaustively cancel `coro_factory()` at checkpoint 1, 2, ..., N until natural completion.

        Fails if:
          - `CancelledError` is swallowed (unless `allow_swallow=True`),
          - Any background tasks are leaked after a cancelled run, or
          - `invariant()` raises an exception after cleanup.
        """
        loop = asyncio.get_running_loop()
        report: CancellationReport[T] = CancellationReport()

        for step in range(1, max_steps + 1):
            pre_tasks = {t for t in asyncio.all_tasks(loop) if not t.done()}
            reached, cancelled_out, result = await _drive_and_cancel_at(coro_factory(), step)

            # Yield one tick so completed tasks finalize
            await asyncio.sleep(0)

            leaked = [t for t in asyncio.all_tasks(loop) if not t.done() and t not in pre_tasks]
            if leaked:
                report.leaked_tasks_at_steps[step] = [t.get_name() for t in leaked]
                for t in leaked:
                    t.cancel()
                await asyncio.gather(*leaked, return_exceptions=True)

            if invariant is not None:
                try:
                    inv_res = invariant()
                    if inspect.isawaitable(inv_res):
                        await inv_res
                except BaseException as err:
                    report.invariant_errors[step] = err

            if not reached:
                report.completed_result = result
                break

            report.checkpoints_tested += 1
            if cancelled_out:
                report.cancelled_cleanly += 1
            elif not allow_swallow:
                report.swallowed_at_steps.append(step)

        errors: list[str] = []
        if report.swallowed_at_steps:
            errors.append(
                f"CancelledError was swallowed at await checkpoint(s): {report.swallowed_at_steps}"
            )
        if report.leaked_tasks_at_steps:
            details = ", ".join(
                f"step {s}: {names}" for s, names in report.leaked_tasks_at_steps.items()
            )
            errors.append(f"Background tasks leaked after cancellation ({details})")
        if report.invariant_errors:
            details = "; ".join(
                f"step {s}: {type(e).__name__}: {e}" for s, e in report.invariant_errors.items()
            )
            errors.append(f"Cleanup invariant failed after cancellation ({details})")

        if errors:
            raise AssertionError("Cancellation safety check failed:\n  - " + "\n  - ".join(errors))

        return report
