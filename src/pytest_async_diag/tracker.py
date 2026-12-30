"""Core asyncio lifecycle instrumentation: loop registry, tasks, stalls, and asyncgens."""

from __future__ import annotations

import asyncio
import contextvars
import fnmatch
import sys
import threading
import time
import traceback
import weakref
from collections import defaultdict
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any, Literal

from pytest_async_diag.config import AsyncDiagConfig

_CURRENT_FRAME: contextvars.ContextVar[ScopeFrame | None] = contextvars.ContextVar(
    "pytest_async_diag_frame", default=None
)

_THREAD_STATE = threading.local()

_INTERNAL_MODULES = (
    "pytest_async_diag",
    "asyncio/",
    "asyncio\\",
    "pluggy",
    "_pytest",
    "xdist/",
    "xdist\\",
    "execnet/",
    "execnet\\",
)

_INTERNAL_CORO_QUALNAMES = frozenset(
    {
        "TestRunner._run_tests_and_fixtures",
    }
)


@dataclass(frozen=True)
class ScopeFrame:
    """Identifies the active pytest fixture, test call, or teardown scope."""

    kind: Literal["fixture", "test", "teardown"]
    name: str
    scope: str
    nodeid: str
    location: str


@dataclass
class LoopRecord:
    """Tracks the lifecycle of a single asyncio event loop instance."""

    loop_id: int
    label: str
    created_by: ScopeFrame | None
    used_by: list[ScopeFrame] = field(default_factory=list)
    closed_by: ScopeFrame | None = None
    is_closed: bool = False


@dataclass(frozen=True)
class TaskOrigin:
    """Creation metadata captured when an asyncio task is spawned."""

    task_name: str
    coro_name: str
    loop_id: int
    created_by: ScopeFrame | None
    stack: tuple[str, ...]


@dataclass(frozen=True)
class LeakedTaskEvent:
    """A background task left running after a test completed."""

    task_name: str
    coro_name: str
    state: str
    created_by: ScopeFrame | None
    stack: tuple[str, ...]
    backend: str = "asyncio"

    def to_dict(self) -> dict[str, Any]:
        return {
            "task_name": self.task_name,
            "coro_name": self.coro_name,
            "state": self.state,
            "backend": self.backend,
            "stack": list(self.stack),
        }


@dataclass(frozen=True)
class SlowCallbackEvent:
    """A synchronous callback or task step that blocked the event loop past the threshold."""

    callback: str
    duration_ms: float
    loop_id: int
    context: ScopeFrame | None
    backend: str = "asyncio"

    def to_dict(self) -> dict[str, Any]:
        return {
            "callback": self.callback,
            "duration_ms": round(self.duration_ms, 2),
            "backend": self.backend,
        }


@dataclass(frozen=True)
class UnclosedAsyncGenEvent:
    """An async generator that was never exhausted or explicitly closed with `aclose()`."""

    name: str
    created_by: ScopeFrame | None

    def to_dict(self) -> dict[str, Any]:
        return {"name": self.name}


@dataclass(frozen=True)
class UnawaitedCoroEvent:
    """A coroutine object that was garbage-collected without being awaited."""

    message: str
    filename: str
    lineno: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "message": self.message,
            "filename": self.filename,
            "lineno": self.lineno,
        }


@dataclass(frozen=True)
class UnclosedTaskGroupEvent:
    """A Trio nursery or AnyIO TaskGroup entered during a test and never exited."""

    kind: str
    name: str
    backend: str
    created_by: ScopeFrame | None
    stack: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "name": self.name,
            "backend": self.backend,
            "stack": list(self.stack),
        }


@dataclass(frozen=True)
class UnclosedResourceEvent:
    """An unclosed aiohttp/httpx client, transport, server, or socket leaked by a test."""

    kind: str
    name: str
    detail: str
    created_by: ScopeFrame | None
    stack: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "name": self.name,
            "detail": self.detail,
            "stack": list(self.stack),
        }


@dataclass
class TestHygieneReport:
    """Aggregated async lifecycle hygiene findings for a single test item."""

    nodeid: str
    leaked_tasks: list[LeakedTaskEvent] = field(default_factory=list)
    slow_callbacks: list[SlowCallbackEvent] = field(default_factory=list)
    unclosed_asyncgens: list[UnclosedAsyncGenEvent] = field(default_factory=list)
    unawaited_coros: list[UnawaitedCoroEvent] = field(default_factory=list)
    unclosed_task_groups: list[UnclosedTaskGroupEvent] = field(default_factory=list)
    unclosed_resources: list[UnclosedResourceEvent] = field(default_factory=list)
    loop_diagnostic: str | None = None

    @property
    def has_findings(self) -> bool:
        return bool(
            self.leaked_tasks
            or self.slow_callbacks
            or self.unclosed_asyncgens
            or self.unawaited_coros
            or self.unclosed_task_groups
            or self.unclosed_resources
        )

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "nodeid": self.nodeid,
            "leaked_tasks": [e.to_dict() for e in self.leaked_tasks],
            "slow_callbacks": [e.to_dict() for e in self.slow_callbacks],
            "unclosed_asyncgens": [e.to_dict() for e in self.unclosed_asyncgens],
            "unawaited_coros": [e.to_dict() for e in self.unawaited_coros],
            "unclosed_task_groups": [e.to_dict() for e in self.unclosed_task_groups],
            "unclosed_resources": [e.to_dict() for e in self.unclosed_resources],
        }
        if self.loop_diagnostic:
            data["loop_diagnostic"] = self.loop_diagnostic
        return data


def capture_user_stack(limit: int = 8, extra_internal: tuple[str, ...] = ()) -> tuple[str, ...]:
    """Capture a filtered traceback excluding pytest, asyncio, and plugin frames."""
    raw = traceback.extract_stack()[:-2]
    skip = _INTERNAL_MODULES + extra_internal
    filtered: list[str] = []
    for frame in raw:
        norm = frame.filename.replace("\\", "/")
        if any(mod in norm for mod in skip):
            continue
        code_line = (frame.line or "").strip()
        filtered.append(f"{frame.filename}:{frame.lineno} in {frame.name} -> {code_line}")
    return tuple(filtered[-limit:])


def _format_handle_callback(handle: asyncio.Handle) -> str:
    cb = getattr(handle, "_callback", None)
    owner = getattr(cb, "__self__", None)
    if isinstance(owner, asyncio.Task):
        coro = owner.get_coro()
        coro_name = getattr(coro, "__qualname__", repr(coro))
        return f"Task({owner.get_name()!r}, coro={coro_name})"
    if cb is not None:
        return getattr(cb, "__qualname__", repr(cb))
    return repr(handle)


def _coro_qualname(task: asyncio.Task[Any]) -> str:
    coro = task.get_coro()
    return getattr(coro, "__qualname__", type(coro).__name__)


def _is_task_cancelling(task: asyncio.Task[Any]) -> bool:
    cancelling_fn = getattr(task, "cancelling", None)
    if callable(cancelling_fn):
        return bool(cancelling_fn() > 0)
    return False


def _is_internal_framework_task(task: asyncio.Task[Any]) -> bool:
    coro = task.get_coro()
    qualname = getattr(coro, "__qualname__", "")
    return qualname in _INTERNAL_CORO_QUALNAMES


def _is_anyio_taskgroup_child(task: asyncio.Task[Any]) -> bool:
    coro = task.get_coro()
    qualname = str(getattr(coro, "__qualname__", ""))
    mod = str(getattr(coro, "__module__", ""))
    return mod.startswith("anyio.") or qualname.startswith("TaskHandle.")


class AsyncLifecycleTracker:
    """Tracks event loops, task ownership, slow callbacks, async generators, and resources."""

    def __init__(self, base_config: AsyncDiagConfig) -> None:
        self.base_config = base_config
        self._installed = False
        self._loop_seq = 0
        self._in_run_depth = 0
        self._pending_agen_finalizers = 0

        self.loops: dict[int, LoopRecord] = {}
        self.test_loops: dict[str, list[int]] = defaultdict(list)
        # Keyed by (fixture_name, scope, location) to prevent cross-file collisions
        self.fixture_loops: dict[tuple[str, str, str], tuple[int, ScopeFrame]] = {}
        self.reports: dict[str, TestHygieneReport] = {}

        self._task_origins: weakref.WeakKeyDictionary[asyncio.Task[Any], TaskOrigin] = (
            weakref.WeakKeyDictionary()
        )
        self._internal_tasks: weakref.WeakSet[asyncio.Task[Any]] = weakref.WeakSet()
        # nodeid -> list of (agen_id, weakref, qualname, frame)
        self._tracked_asyncgens: dict[
            str, list[tuple[int, weakref.ref[Any], str, ScopeFrame | None]]
        ] = defaultdict(list)
        # agen_id -> (nodeid, qualname, frame) for fast lookup in finalizer hooks
        self._agen_index: dict[int, tuple[str, str, ScopeFrame | None]] = {}
        self._reported_agens: dict[str, set[int]] = defaultdict(set)
        self._reported_coro_warnings: dict[str, set[tuple[str, str, int]]] = defaultdict(set)

        self._active_item_config: dict[str, AsyncDiagConfig] = {}
        self._runtime_allow_leaks: set[str] = set()
        self._runtime_allow_resources: set[str] = set()

        # Saved originals for clean uninstall
        self._orig_run_until_complete: Any = None
        self._orig_close: Any = None
        self._orig_handle_run: Any = None
        self._orig_runner_run: Any = None
        self._orig_asyncgen_hooks: Any = None
        self._orig_loop_firstiter: Any = None
        self._orig_loop_finalizer: Any = None

    @property
    def is_installed(self) -> bool:
        return self._installed

    def set_item_config(self, nodeid: str, cfg: AsyncDiagConfig) -> None:
        self._active_item_config[nodeid] = cfg

    def get_item_config(self, nodeid: str) -> AsyncDiagConfig:
        return self._active_item_config.get(nodeid, self.base_config)

    def allow_leaked_tasks_for(self, nodeid: str) -> None:
        self._runtime_allow_leaks.add(nodeid)

    def allow_unclosed_resources_for(self, nodeid: str) -> None:
        self._runtime_allow_resources.add(nodeid)

    def is_leaked_tasks_allowed(self, nodeid: str) -> bool:
        return nodeid in self._runtime_allow_leaks

    def is_unclosed_resources_allowed(self, nodeid: str) -> bool:
        return nodeid in self._runtime_allow_resources

    def get_report(self, nodeid: str) -> TestHygieneReport:
        if nodeid not in self.reports:
            self.reports[nodeid] = TestHygieneReport(nodeid=nodeid)
        return self.reports[nodeid]

    def current_frame(self) -> ScopeFrame | None:
        frame = _CURRENT_FRAME.get()
        if frame is not None:
            return frame
        stack: list[ScopeFrame] | None = getattr(_THREAD_STATE, "frame_stack", None)
        if stack:
            return stack[-1]
        return None

    def active_thread_frame(self) -> ScopeFrame | None:
        """Return the top ScopeFrame on the current thread (used by Trio instruments)."""
        stack: list[ScopeFrame] | None = getattr(_THREAD_STATE, "frame_stack", None)
        if stack:
            return stack[-1]
        return _CURRENT_FRAME.get()

    @contextmanager
    def scope_context(self, frame: ScopeFrame) -> Iterator[None]:
        token = _CURRENT_FRAME.set(frame)
        stack: list[ScopeFrame] | None = getattr(_THREAD_STATE, "frame_stack", None)
        if stack is None:
            stack = []
            _THREAD_STATE.frame_stack = stack
        stack.append(frame)
        try:
            yield
        finally:
            stack.pop()
            _CURRENT_FRAME.reset(token)

    def _register_loop(self, loop: asyncio.AbstractEventLoop) -> LoopRecord:
        loop_id = id(loop)
        rec = self.loops.get(loop_id)
        if rec is None:
            self._loop_seq += 1
            rec = LoopRecord(
                loop_id=loop_id,
                label=f"Loop #{self._loop_seq} (0x{loop_id:x})",
                created_by=self.current_frame(),
            )
            self.loops[loop_id] = rec
        self._ensure_task_factory(loop)
        return rec

    def _ensure_task_factory(self, loop: asyncio.AbstractEventLoop) -> None:
        existing = loop.get_task_factory()
        if getattr(existing, "_async_diag_wrapped", False):
            return

        def wrapped_factory(
            lp: asyncio.AbstractEventLoop,
            coro: Any,
            **kwargs: Any,
        ) -> asyncio.Task[Any]:
            task: Any
            if existing is not None:
                task = existing(lp, coro, **kwargs) if kwargs else existing(lp, coro)
            else:
                task = asyncio.Task(coro, loop=lp, **kwargs)

            if (
                type(coro).__name__ == "async_generator_athrow"
                and self._pending_agen_finalizers > 0
            ):
                self._pending_agen_finalizers -= 1
                self._internal_tasks.add(task)
                return task  # type: ignore[no-any-return]

            frame = _CURRENT_FRAME.get()
            try:
                cur = asyncio.current_task(lp)
            except Exception:
                cur = None
            if (cur is not None and _is_internal_framework_task(cur)) or frame is None:
                frame = self.active_thread_frame()

            self._task_origins[task] = TaskOrigin(
                task_name=task.get_name(),
                coro_name=getattr(coro, "__qualname__", type(coro).__name__),
                loop_id=id(lp),
                created_by=frame,
                stack=capture_user_stack(),
            )
            return task  # type: ignore[no-any-return]

        wrapped_factory._async_diag_wrapped = True  # type: ignore[attr-defined]
        loop.set_task_factory(wrapped_factory)

    def _record_loop_usage(self, loop: asyncio.AbstractEventLoop) -> LoopRecord:
        rec = self._register_loop(loop)
        frame = self.current_frame()
        if frame is not None:
            if not rec.used_by or rec.used_by[-1] != frame:
                rec.used_by.append(frame)
            if frame.kind == "test":
                if rec.loop_id not in self.test_loops[frame.nodeid]:
                    self.test_loops[frame.nodeid].append(rec.loop_id)
            elif frame.kind == "fixture":
                self.fixture_loops[(frame.name, frame.scope, frame.location)] = (
                    rec.loop_id,
                    frame,
                )
        return rec

    def is_ignored_task_name(self, names: tuple[str, ...], cfg: AsyncDiagConfig) -> bool:
        if not cfg.ignore_task_patterns:
            return False
        return any(
            fnmatch.fnmatch(candidate, pat)
            for candidate in names
            for pat in cfg.ignore_task_patterns
        )

    def _is_ignored_task(self, task: asyncio.Task[Any], cfg: AsyncDiagConfig) -> bool:
        return self.is_ignored_task_name((task.get_name(), _coro_qualname(task)), cfg)

    def _check_and_cleanup_leaks(
        self,
        loop: asyncio.AbstractEventLoop,
        frame: ScopeFrame,
        pre_tasks: set[asyncio.Task[Any]],
        root_future: Any,
        run_fn: Callable[[Any], Any],
    ) -> None:
        cfg = self.get_item_config(frame.nodeid)
        if (
            cfg.mode == "off"
            or not cfg.detect_leaked_tasks
            or frame.nodeid in self._runtime_allow_leaks
        ):
            return

        leaked: list[asyncio.Task[Any]] = []
        for task in asyncio.all_tasks(loop):
            if (
                task.done()
                or task in pre_tasks
                or task is root_future
                or task in self._internal_tasks
                or _is_internal_framework_task(task)
            ):
                continue
            origin = self._task_origins.get(task)
            # Exclude tasks legitimately owned by a broader-scoped fixture
            if (
                origin is not None
                and origin.created_by is not None
                and origin.created_by.kind == "fixture"
                and origin.created_by.scope != "function"
            ):
                continue
            if self._is_ignored_task(task, cfg):
                continue
            leaked.append(task)

        if not leaked:
            return

        report = self.get_report(frame.nodeid)
        for task in leaked:
            origin = self._task_origins.get(task)
            state = "cancelling (unawaited)" if _is_task_cancelling(task) else "pending"
            report.leaked_tasks.append(
                LeakedTaskEvent(
                    task_name=task.get_name(),
                    coro_name=origin.coro_name if origin else _coro_qualname(task),
                    state=state,
                    created_by=origin.created_by if origin else frame,
                    stack=origin.stack if origin else (),
                    backend="asyncio",
                )
            )

        if cfg.cancel_leaked_tasks and not loop.is_closed():
            cancellable = [t for t in leaked if not _is_anyio_taskgroup_child(t)]
            for task in cancellable:
                task.cancel()
            if cancellable:
                try:

                    async def _drain() -> None:
                        await asyncio.wait_for(
                            asyncio.gather(*cancellable, return_exceptions=True),
                            timeout=1.0,
                        )

                    run_fn(_drain())
                except Exception:
                    pass

    def _on_asyncgen_firstiter(self, agen: Any) -> None:
        frame = self.active_thread_frame()
        if frame is not None and frame.kind == "test":
            agen_id = id(agen)
            if agen_id not in self._agen_index:
                qualname = getattr(agen, "__qualname__", type(agen).__name__)
                self._agen_index[agen_id] = (frame.nodeid, qualname, frame)
                self._tracked_asyncgens[frame.nodeid].append(
                    (agen_id, weakref.ref(agen), qualname, frame)
                )

    def _on_asyncgen_finalized(self, agen: Any) -> None:
        if getattr(agen, "ag_frame", None) is None:
            return
        agen_id = id(agen)
        meta = self._agen_index.pop(agen_id, None)
        if meta is not None:
            nodeid, qualname, frame = meta
        else:
            frame = self.active_thread_frame()
            if frame is None or frame.kind != "test":
                return
            nodeid = frame.nodeid
            qualname = getattr(agen, "__qualname__", type(agen).__name__)
        self._record_unclosed_asyncgen(nodeid, agen_id, qualname, frame)

    def _record_unclosed_asyncgen(
        self,
        nodeid: str,
        agen_id: int,
        qualname: str,
        frame: ScopeFrame | None,
    ) -> None:
        cfg = self.get_item_config(nodeid)
        if cfg.mode == "off" or not cfg.detect_unclosed_asyncgens:
            return
        reported = self._reported_agens[nodeid]
        if agen_id in reported:
            return
        reported.add(agen_id)
        self.get_report(nodeid).unclosed_asyncgens.append(
            UnclosedAsyncGenEvent(name=qualname, created_by=frame)
        )

    def check_unclosed_asyncgens(self, nodeid: str, *, clear: bool = True) -> None:
        cfg = self.get_item_config(nodeid)
        tracked = (
            self._tracked_asyncgens.pop(nodeid, [])
            if clear
            else list(self._tracked_asyncgens.get(nodeid, ()))
        )
        if cfg.mode == "off" or not cfg.detect_unclosed_asyncgens:
            if clear:
                for agen_id, _, _, _ in tracked:
                    self._agen_index.pop(agen_id, None)
            return

        for agen_id, ref, qualname, frame in tracked:
            agen = ref()
            if agen is not None and getattr(agen, "ag_frame", None) is not None:
                self._record_unclosed_asyncgen(nodeid, agen_id, qualname, frame)
            if clear:
                self._agen_index.pop(agen_id, None)

    def record_unawaited_coro(self, nodeid: str, message: str, filename: str, lineno: int) -> None:
        cfg = self.get_item_config(nodeid)
        if cfg.mode == "off" or not cfg.detect_unawaited_coros:
            return
        key = (message, filename, lineno)
        seen = self._reported_coro_warnings[nodeid]
        if key in seen:
            return
        seen.add(key)
        self.get_report(nodeid).unawaited_coros.append(
            UnawaitedCoroEvent(message=message, filename=filename, lineno=lineno)
        )

    def record_slow_callback(
        self,
        nodeid: str,
        callback: str,
        duration_ms: float,
        *,
        loop_id: int = 0,
        context: ScopeFrame | None = None,
        backend: str = "asyncio",
    ) -> None:
        cfg = self.get_item_config(nodeid)
        if cfg.mode == "off" or cfg.slow_callback_ms <= 0:
            return
        if duration_ms >= cfg.slow_callback_ms:
            self.get_report(nodeid).slow_callbacks.append(
                SlowCallbackEvent(
                    callback=callback,
                    duration_ms=duration_ms,
                    loop_id=loop_id,
                    context=context,
                    backend=backend,
                )
            )

    def record_leaked_task(self, nodeid: str, event: LeakedTaskEvent) -> None:
        cfg = self.get_item_config(nodeid)
        if (
            cfg.mode == "off"
            or not cfg.detect_leaked_tasks
            or nodeid in self._runtime_allow_leaks
        ):
            return
        if self.is_ignored_task_name((event.task_name, event.coro_name), cfg):
            return
        self.get_report(nodeid).leaked_tasks.append(event)

    def record_unclosed_task_group(self, nodeid: str, event: UnclosedTaskGroupEvent) -> None:
        cfg = self.get_item_config(nodeid)
        if cfg.mode == "off" or not cfg.detect_trio_anyio_leaks:
            return
        self.get_report(nodeid).unclosed_task_groups.append(event)

    def record_unclosed_resource(self, nodeid: str, event: UnclosedResourceEvent) -> None:
        cfg = self.get_item_config(nodeid)
        if (
            cfg.mode == "off"
            or not cfg.detect_unclosed_resources
            or nodeid in self._runtime_allow_resources
        ):
            return
        self.get_report(nodeid).unclosed_resources.append(event)

    def install(self) -> None:
        if self._installed:
            return
        self._installed = True
        _HOOK_DISPATCHER.push(self)

    def uninstall(self) -> None:
        if not self._installed:
            return
        self._installed = False
        _HOOK_DISPATCHER.remove(self)


class _GlobalAsyncHookDispatcher:
    """Installs stdlib asyncio hooks once and dispatches exclusively to the topmost active tracker.

    This guarantees zero wrapper stacking and full isolation for nested in-process pytest
    sessions (such as `pytester.runpytest()`).
    """

    def __init__(self) -> None:
        self._stack: list[AsyncLifecycleTracker] = []
        self._installed = False
        self._orig_run_until_complete: Any = None
        self._orig_close: Any = None
        self._orig_handle_run: Any = None
        self._orig_runner_run: Any = None
        self._orig_asyncgen_hooks: Any = None
        self._orig_loop_firstiter: Any = None
        self._orig_loop_finalizer: Any = None

    def active(self) -> AsyncLifecycleTracker | None:
        return self._stack[-1] if self._stack else None

    def push(self, tracker: AsyncLifecycleTracker) -> None:
        self._stack.append(tracker)
        if not self._installed:
            self._install_hooks()

    def remove(self, tracker: AsyncLifecycleTracker) -> None:
        for idx in range(len(self._stack) - 1, -1, -1):
            if self._stack[idx] is tracker:
                self._stack.pop(idx)
                break
        if not self._stack and self._installed:
            self._uninstall_hooks()

    def _install_hooks(self) -> None:
        self._installed = True
        disp = self

        # 1. Wrap BaseEventLoop.run_until_complete
        self._orig_run_until_complete = asyncio.BaseEventLoop.run_until_complete

        def patched_run_until_complete(self_loop: asyncio.BaseEventLoop, future: Any) -> Any:
            tracker = disp.active()
            if tracker is None:
                return disp._orig_run_until_complete(self_loop, future)

            tracker._record_loop_usage(self_loop)
            frame = _CURRENT_FRAME.get()
            track_leaks = (
                tracker._in_run_depth == 0 and frame is not None and frame.kind == "test"
            )
            pre_tasks: set[asyncio.Task[Any]] = set()
            if track_leaks:
                pre_tasks = {
                    t for t in asyncio.all_tasks(self_loop) if not t.done() and t is not future
                }

            tracker._in_run_depth += 1
            try:
                return disp._orig_run_until_complete(self_loop, future)
            finally:
                tracker._in_run_depth -= 1
                if track_leaks and frame is not None and not self_loop.is_closed():
                    tracker.check_unclosed_asyncgens(frame.nodeid, clear=False)
                    tracker._check_and_cleanup_leaks(
                        self_loop,
                        frame,
                        pre_tasks,
                        future,
                        lambda coro: disp._orig_run_until_complete(self_loop, coro),
                    )

        asyncio.BaseEventLoop.run_until_complete = patched_run_until_complete  # type: ignore[assignment,method-assign]

        # 2. Wrap BaseEventLoop.close
        self._orig_close = asyncio.BaseEventLoop.close

        def patched_close(self_loop: asyncio.BaseEventLoop) -> None:
            tracker = disp.active()
            if tracker is not None:
                rec = tracker.loops.get(id(self_loop))
                if rec is not None:
                    rec.is_closed = True
                    rec.closed_by = tracker.current_frame()
            disp._orig_close(self_loop)

        asyncio.BaseEventLoop.close = patched_close  # type: ignore[assignment,method-assign]

        # 3. Wrap asyncio.Runner.run for non-BaseEventLoop implementations (e.g., uvloop)
        runner_cls: Any = getattr(asyncio, "Runner", None)
        if runner_cls is not None:
            self._orig_runner_run = runner_cls.run

            def patched_runner_run(self_runner: Any, coro: Any, *, context: Any = None) -> Any:
                tracker = disp.active()
                if tracker is None:
                    return disp._orig_runner_run(self_runner, coro, context=context)

                loop = getattr(self_runner, "_loop", None)
                if loop is None and hasattr(self_runner, "_lazy_init"):
                    try:
                        self_runner._lazy_init()
                        loop = getattr(self_runner, "_loop", None)
                    except Exception:
                        loop = None

                is_custom_loop = loop is not None and not isinstance(
                    loop, asyncio.BaseEventLoop
                )
                frame = _CURRENT_FRAME.get()
                track_leaks = (
                    is_custom_loop
                    and tracker._in_run_depth == 0
                    and frame is not None
                    and frame.kind == "test"
                )
                pre_tasks: set[asyncio.Task[Any]] = set()
                if is_custom_loop and loop is not None:
                    tracker._record_loop_usage(loop)
                    if track_leaks:
                        pre_tasks = {t for t in asyncio.all_tasks(loop) if not t.done()}

                if is_custom_loop:
                    tracker._in_run_depth += 1
                try:
                    return disp._orig_runner_run(self_runner, coro, context=context)
                finally:
                    if is_custom_loop:
                        tracker._in_run_depth -= 1
                        if (
                            track_leaks
                            and frame is not None
                            and loop is not None
                            and not loop.is_closed()
                        ):
                            tracker.check_unclosed_asyncgens(frame.nodeid, clear=False)
                            tracker._check_and_cleanup_leaks(
                                loop,
                                frame,
                                pre_tasks,
                                None,
                                lambda c: loop.run_until_complete(c),
                            )

            runner_cls.run = patched_runner_run

        # 4. Wrap asyncio.Handle._run to detect event-loop blocking stalls
        self._orig_handle_run = asyncio.Handle._run

        def patched_handle_run(self_handle: asyncio.Handle) -> None:
            tracker = disp.active()
            if tracker is None:
                disp._orig_handle_run(self_handle)
                return

            frame = _CURRENT_FRAME.get()
            cfg = (
                tracker.get_item_config(frame.nodeid)
                if frame is not None
                else tracker.base_config
            )
            threshold_ms = cfg.slow_callback_ms
            if cfg.mode == "off" or threshold_ms <= 0:
                disp._orig_handle_run(self_handle)
                return

            start = time.perf_counter()
            try:
                disp._orig_handle_run(self_handle)
            finally:
                elapsed_ms = (time.perf_counter() - start) * 1000.0
                if elapsed_ms >= threshold_ms and frame is not None and frame.kind == "test":
                    loop = getattr(self_handle, "_loop", None)
                    tracker.record_slow_callback(
                        frame.nodeid,
                        callback=_format_handle_callback(self_handle),
                        duration_ms=elapsed_ms,
                        loop_id=id(loop) if loop is not None else 0,
                        context=frame,
                        backend="asyncio",
                    )

        asyncio.Handle._run = patched_handle_run  # type: ignore[assignment,method-assign]

        # 5. Hook BaseEventLoop asyncgen hooks
        base_loop_cls: Any = asyncio.BaseEventLoop
        if hasattr(base_loop_cls, "_asyncgen_firstiter_hook"):
            self._orig_loop_firstiter = base_loop_cls._asyncgen_firstiter_hook

            def patched_loop_firstiter(self_loop: asyncio.BaseEventLoop, agen: Any) -> None:
                tracker = disp.active()
                if tracker is not None:
                    tracker._on_asyncgen_firstiter(agen)
                disp._orig_loop_firstiter(self_loop, agen)

            base_loop_cls._asyncgen_firstiter_hook = patched_loop_firstiter

        if hasattr(base_loop_cls, "_asyncgen_finalizer_hook"):
            self._orig_loop_finalizer = base_loop_cls._asyncgen_finalizer_hook

            def patched_loop_finalizer(self_loop: asyncio.BaseEventLoop, agen: Any) -> None:
                tracker = disp.active()
                if tracker is not None:
                    tracker._on_asyncgen_finalized(agen)
                    if not self_loop.is_closed():
                        tracker._pending_agen_finalizers += 1
                disp._orig_loop_finalizer(self_loop, agen)

            base_loop_cls._asyncgen_finalizer_hook = patched_loop_finalizer

        # 6. Chain sys.set_asyncgen_hooks for non-BaseEventLoop runners (e.g., Trio / uvloop)
        prev_hooks = sys.get_asyncgen_hooks()
        self._orig_asyncgen_hooks = prev_hooks

        def firstiter_hook(agen: Any) -> None:
            tracker = disp.active()
            if tracker is not None:
                tracker._on_asyncgen_firstiter(agen)
            if prev_hooks.firstiter is not None:
                prev_hooks.firstiter(agen)

        def finalizer_hook(agen: Any) -> None:
            tracker = disp.active()
            if tracker is not None:
                tracker._on_asyncgen_finalized(agen)
            if prev_hooks.finalizer is not None:
                prev_hooks.finalizer(agen)

        sys.set_asyncgen_hooks(firstiter=firstiter_hook, finalizer=finalizer_hook)

    def _uninstall_hooks(self) -> None:
        self._installed = False
        base_loop_cls: Any = asyncio.BaseEventLoop
        if self._orig_run_until_complete is not None:
            base_loop_cls.run_until_complete = self._orig_run_until_complete
        if self._orig_close is not None:
            base_loop_cls.close = self._orig_close
        runner_cls: Any = getattr(asyncio, "Runner", None)
        if self._orig_runner_run is not None and runner_cls is not None:
            runner_cls.run = self._orig_runner_run
        if self._orig_handle_run is not None:
            handle_cls: Any = asyncio.Handle
            handle_cls._run = self._orig_handle_run
        if self._orig_loop_firstiter is not None:
            base_loop_cls._asyncgen_firstiter_hook = self._orig_loop_firstiter
        if self._orig_loop_finalizer is not None:
            base_loop_cls._asyncgen_finalizer_hook = self._orig_loop_finalizer
        if self._orig_asyncgen_hooks is not None:
            sys.set_asyncgen_hooks(
                firstiter=self._orig_asyncgen_hooks.firstiter,
                finalizer=self._orig_asyncgen_hooks.finalizer,
            )


_HOOK_DISPATCHER = _GlobalAsyncHookDispatcher()
