"""Native Trio and AnyIO structured-concurrency leak and stall instrumentation."""

from __future__ import annotations

import sys
import time
import weakref
from collections import defaultdict
from typing import Any

from pytest_async_diag.tracker import (
    AsyncLifecycleTracker,
    LeakedTaskEvent,
    ScopeFrame,
    UnclosedTaskGroupEvent,
    capture_user_stack,
)

_TRIO_INTERNAL_MODULES = (
    "trio/",
    "trio\\",
    "anyio/",
    "anyio\\",
)

_IGNORED_TRIO_TASK_SUBSTRINGS = (
    "_run_tests_and_fixtures",
    "trio._core.",
    "<init>",
    "<Trio",
)


def _is_internal_trio_task(task: Any) -> bool:
    name = str(getattr(task, "name", ""))
    if name.startswith("<"):
        return True
    if any(sub in name for sub in _IGNORED_TRIO_TASK_SUBSTRINGS):
        return True
    coro = getattr(task, "coro", None)
    qualname = str(getattr(coro, "__qualname__", ""))
    return "_run_tests_and_fixtures" in qualname


def _trio_task_coro_name(task: Any) -> str:
    coro = getattr(task, "coro", None)
    if coro is not None:
        return str(getattr(coro, "__qualname__", type(coro).__name__))
    return str(getattr(task, "name", "trio-task"))


class _TrioAnyioState:
    """Per-tracker state for live Trio tasks and entered structured-concurrency scopes."""

    def __init__(self) -> None:
        # nodeid -> {task_id: (weakref, task_name, coro_name, frame, stack)}
        self.live_trio_tasks: dict[
            str, dict[int, tuple[weakref.ref[Any], str, str, ScopeFrame, tuple[str, ...]]]
        ] = defaultdict(dict)
        # task_id -> nodeid
        self.trio_task_owner: dict[int, str] = {}
        # nodeid -> {scope_id: UnclosedTaskGroupEvent}
        self.open_scopes: dict[str, dict[int, UnclosedTaskGroupEvent]] = defaultdict(dict)
        # scope_id -> nodeid
        self.scope_owner: dict[int, str] = {}


class _TrioAnyioHookDispatcher:
    """Installs Trio and AnyIO hooks lazily once and dispatches to the topmost active tracker."""

    def __init__(self) -> None:
        self._stack: list[tuple[AsyncLifecycleTracker, _TrioAnyioState]] = []
        self._trio_instrument_mod: Any = None
        self._trio_instrument_instance: Any = None
        self._hooked_trio_mod: Any = None
        self._hooked_trio_run_mod: Any = None
        self._hooked_anyio_asyncio_mod: Any = None
        self._hooked_anyio_trio_mod: Any = None

        # Saved originals
        self._orig_trio_run: Any = None
        self._orig_trio_start_guest_run: Any = None
        self._orig_nursery_aenter: Any = None
        self._orig_nursery_aexit: Any = None
        self._orig_anyio_asyncio_aenter: Any = None
        self._orig_anyio_asyncio_aexit: Any = None
        self._orig_anyio_trio_aenter: Any = None
        self._orig_anyio_trio_aexit: Any = None

    def active(self) -> tuple[AsyncLifecycleTracker, _TrioAnyioState] | None:
        return self._stack[-1] if self._stack else None

    def state_for(self, tracker: AsyncLifecycleTracker) -> _TrioAnyioState | None:
        for trk, st in reversed(self._stack):
            if trk is tracker:
                return st
        return None

    def push(self, tracker: AsyncLifecycleTracker) -> None:
        self._stack.append((tracker, _TrioAnyioState()))
        self.ensure_hooks_installed()

    def remove(self, tracker: AsyncLifecycleTracker) -> None:
        for idx in range(len(self._stack) - 1, -1, -1):
            if self._stack[idx][0] is tracker:
                self._stack.pop(idx)
                break
        if not self._stack:
            self._uninstall_all()

    def ensure_hooks_installed(self) -> None:
        """Lazily install hooks for any Trio/AnyIO modules currently loaded in `sys.modules`."""
        if not self._stack:
            return
        if "trio" in sys.modules:
            self._install_trio_hooks()
            self._install_trio_nursery_hooks()
        if "anyio._backends._asyncio" in sys.modules:
            self._install_anyio_asyncio_tg_hooks()
        if "anyio._backends._trio" in sys.modules:
            self._install_anyio_trio_tg_hooks()

    def _get_trio_instrument(self) -> Any:
        trio: Any = sys.modules["trio"]
        if self._trio_instrument_instance is not None and self._trio_instrument_mod is trio:
            return self._trio_instrument_instance

        disp = self
        base_instrument: type[Any] = trio.abc.Instrument

        class _TrioDiagInstrument(base_instrument):  # type: ignore[misc]
            def __init__(self) -> None:
                self._step_starts: dict[int, float] = {}

            def before_task_step(self, task: Any) -> None:
                pair = disp.active()
                if pair is None:
                    return
                tracker, _ = pair
                frame = tracker.active_thread_frame()
                if frame is None or frame.kind != "test":
                    return
                cfg = tracker.get_item_config(frame.nodeid)
                if (
                    cfg.mode == "off"
                    or not cfg.detect_trio_anyio_leaks
                    or cfg.slow_callback_ms <= 0
                ):
                    return
                self._step_starts[id(task)] = time.perf_counter()

            def after_task_step(self, task: Any) -> None:
                start = self._step_starts.pop(id(task), None)
                if start is None:
                    return
                pair = disp.active()
                if pair is None:
                    return
                tracker, _ = pair
                frame = tracker.active_thread_frame()
                if frame is None or frame.kind != "test":
                    return
                elapsed_ms = (time.perf_counter() - start) * 1000.0
                tracker.record_slow_callback(
                    frame.nodeid,
                    callback=f"TrioTask({getattr(task, 'name', repr(task))!r})",
                    duration_ms=elapsed_ms,
                    loop_id=0,
                    context=frame,
                    backend="trio",
                )

            def task_spawned(self, task: Any) -> None:
                pair = disp.active()
                if pair is None:
                    return
                tracker, state = pair
                frame = tracker.active_thread_frame()
                if frame is None or frame.kind != "test":
                    return
                cfg = tracker.get_item_config(frame.nodeid)
                if cfg.mode == "off" or not cfg.detect_trio_anyio_leaks:
                    return
                if _is_internal_trio_task(task):
                    return

                task_id = id(task)
                task_name = str(getattr(task, "name", f"TrioTask-{task_id}"))
                coro_name = _trio_task_coro_name(task)
                stack = capture_user_stack(extra_internal=_TRIO_INTERNAL_MODULES)
                state.live_trio_tasks[frame.nodeid][task_id] = (
                    weakref.ref(task),
                    task_name,
                    coro_name,
                    frame,
                    stack,
                )
                state.trio_task_owner[task_id] = frame.nodeid

            def task_exited(self, task: Any) -> None:
                self._step_starts.pop(id(task), None)
                pair = disp.active()
                if pair is None:
                    return
                _, state = pair
                task_id = id(task)
                owner = state.trio_task_owner.pop(task_id, None)
                if owner is not None:
                    state.live_trio_tasks[owner].pop(task_id, None)

        self._trio_instrument_mod = trio
        self._trio_instrument_instance = _TrioDiagInstrument()
        return self._trio_instrument_instance

    def _install_trio_hooks(self) -> None:
        trio: Any = sys.modules.get("trio")
        if trio is None or trio is self._hooked_trio_mod:
            return
        self._hooked_trio_mod = trio
        disp = self

        orig_trio_run = trio.run
        self._orig_trio_run = orig_trio_run

        def patched_trio_run(async_fn: Any, *args: Any, **kwargs: Any) -> Any:
            if disp.active() is not None:
                inst = disp._get_trio_instrument()
                existing = list(kwargs.get("instruments") or ())
                if inst not in existing:
                    existing.append(inst)
                kwargs["instruments"] = existing
            return orig_trio_run(async_fn, *args, **kwargs)

        trio.run = patched_trio_run

        if hasattr(trio, "lowlevel") and hasattr(trio.lowlevel, "start_guest_run"):
            orig_guest_run = trio.lowlevel.start_guest_run
            self._orig_trio_start_guest_run = orig_guest_run

            def patched_start_guest_run(async_fn: Any, *args: Any, **kwargs: Any) -> Any:
                if disp.active() is not None:
                    inst = disp._get_trio_instrument()
                    existing = list(kwargs.get("instruments") or ())
                    if inst not in existing:
                        existing.append(inst)
                    kwargs["instruments"] = existing
                return orig_guest_run(async_fn, *args, **kwargs)

            trio.lowlevel.start_guest_run = patched_start_guest_run

    def _install_trio_nursery_hooks(self) -> None:
        trio_run_mod = sys.modules.get("trio._core._run")
        if (
            trio_run_mod is None
            or trio_run_mod is self._hooked_trio_run_mod
            or not hasattr(trio_run_mod, "NurseryManager")
        ):
            return
        self._hooked_trio_run_mod = trio_run_mod
        disp = self
        cls = trio_run_mod.NurseryManager
        orig_aenter = cls.__aenter__
        orig_aexit = cls.__aexit__
        self._orig_nursery_aenter = orig_aenter
        self._orig_nursery_aexit = orig_aexit

        async def patched_aenter(self_nm: Any) -> Any:
            res = await orig_aenter(self_nm)
            disp._record_scope_enter(self_nm, kind="TrioNursery", backend="trio")
            return res

        async def patched_aexit(self_nm: Any, *args: Any) -> Any:
            disp._record_scope_exit(self_nm)
            return await orig_aexit(self_nm, *args)

        cls.__aenter__ = patched_aenter
        cls.__aexit__ = patched_aexit

    def _install_anyio_asyncio_tg_hooks(self) -> None:
        mod = sys.modules.get("anyio._backends._asyncio")
        if (
            mod is None
            or mod is self._hooked_anyio_asyncio_mod
            or not hasattr(mod, "TaskGroup")
        ):
            return
        self._hooked_anyio_asyncio_mod = mod
        disp = self
        cls = mod.TaskGroup
        orig_aenter = cls.__aenter__
        orig_aexit = cls.__aexit__
        self._orig_anyio_asyncio_aenter = orig_aenter
        self._orig_anyio_asyncio_aexit = orig_aexit

        async def patched_aenter(self_tg: Any) -> Any:
            res = await orig_aenter(self_tg)
            disp._record_scope_enter(self_tg, kind="AnyIO TaskGroup", backend="asyncio")
            return res

        async def patched_aexit(self_tg: Any, *args: Any) -> Any:
            disp._record_scope_exit(self_tg)
            return await orig_aexit(self_tg, *args)

        cls.__aenter__ = patched_aenter
        cls.__aexit__ = patched_aexit

    def _install_anyio_trio_tg_hooks(self) -> None:
        mod = sys.modules.get("anyio._backends._trio")
        if (
            mod is None
            or mod is self._hooked_anyio_trio_mod
            or not hasattr(mod, "TaskGroup")
        ):
            return
        self._hooked_anyio_trio_mod = mod
        disp = self
        cls = mod.TaskGroup
        orig_aenter = cls.__aenter__
        orig_aexit = cls.__aexit__
        self._orig_anyio_trio_aenter = orig_aenter
        self._orig_anyio_trio_aexit = orig_aexit

        async def patched_aenter(self_tg: Any) -> Any:
            res = await orig_aenter(self_tg)
            disp._record_scope_enter(self_tg, kind="AnyIO TaskGroup", backend="trio")
            return res

        async def patched_aexit(self_tg: Any, *args: Any) -> Any:
            disp._record_scope_exit(self_tg)
            return await orig_aexit(self_tg, *args)

        cls.__aenter__ = patched_aenter
        cls.__aexit__ = patched_aexit

    def _record_scope_enter(self, scope_obj: Any, *, kind: str, backend: str) -> None:
        pair = self.active()
        if pair is None:
            return
        tracker, state = pair
        frame = tracker.active_thread_frame()
        if frame is None or frame.kind != "test":
            return
        cfg = tracker.get_item_config(frame.nodeid)
        if cfg.mode == "off" or not cfg.detect_trio_anyio_leaks:
            return
        scope_id = id(scope_obj)
        stack = capture_user_stack(extra_internal=_TRIO_INTERNAL_MODULES)
        state.open_scopes[frame.nodeid][scope_id] = UnclosedTaskGroupEvent(
            kind=kind,
            name=f"{type(scope_obj).__name__}@0x{scope_id:x}",
            backend=backend,
            created_by=frame,
            stack=stack,
        )
        state.scope_owner[scope_id] = frame.nodeid

    def _record_scope_exit(self, scope_obj: Any) -> None:
        pair = self.active()
        if pair is None:
            return
        _, state = pair
        scope_id = id(scope_obj)
        owner = state.scope_owner.pop(scope_id, None)
        if owner is not None:
            state.open_scopes[owner].pop(scope_id, None)

    def check_test_leaks(self, tracker: AsyncLifecycleTracker, nodeid: str) -> None:
        """Report Trio tasks or Trio/AnyIO structured-concurrency scopes still open at test exit."""
        state = self.state_for(tracker)
        if state is None:
            return
        cfg = tracker.get_item_config(nodeid)

        live_tasks = state.live_trio_tasks.pop(nodeid, {})
        for task_id, (ref, task_name, coro_name, frame, stack) in live_tasks.items():
            state.trio_task_owner.pop(task_id, None)
            if cfg.mode == "off" or not cfg.detect_trio_anyio_leaks:
                continue
            task_obj = ref()
            if task_obj is not None:
                tracker.record_leaked_task(
                    nodeid,
                    LeakedTaskEvent(
                        task_name=task_name,
                        coro_name=coro_name,
                        state="pending",
                        created_by=frame,
                        stack=stack,
                        backend="trio",
                    ),
                )

        open_scopes = state.open_scopes.pop(nodeid, {})
        for scope_id, ev in open_scopes.items():
            state.scope_owner.pop(scope_id, None)
            if cfg.mode == "off" or not cfg.detect_trio_anyio_leaks:
                continue
            tracker.record_unclosed_task_group(nodeid, ev)

    def _uninstall_all(self) -> None:
        if self._hooked_trio_mod is not None:
            trio = self._hooked_trio_mod
            if self._orig_trio_run is not None:
                trio.run = self._orig_trio_run
            if (
                self._orig_trio_start_guest_run is not None
                and hasattr(trio, "lowlevel")
            ):
                trio.lowlevel.start_guest_run = self._orig_trio_start_guest_run
        self._hooked_trio_mod = None
        self._trio_instrument_mod = None
        self._trio_instrument_instance = None

        if self._hooked_trio_run_mod is not None:
            cls = self._hooked_trio_run_mod.NurseryManager
            if self._orig_nursery_aenter is not None:
                cls.__aenter__ = self._orig_nursery_aenter
            if self._orig_nursery_aexit is not None:
                cls.__aexit__ = self._orig_nursery_aexit
        self._hooked_trio_run_mod = None

        if self._hooked_anyio_asyncio_mod is not None:
            cls = self._hooked_anyio_asyncio_mod.TaskGroup
            if self._orig_anyio_asyncio_aenter is not None:
                cls.__aenter__ = self._orig_anyio_asyncio_aenter
            if self._orig_anyio_asyncio_aexit is not None:
                cls.__aexit__ = self._orig_anyio_asyncio_aexit
        self._hooked_anyio_asyncio_mod = None

        if self._hooked_anyio_trio_mod is not None:
            cls = self._hooked_anyio_trio_mod.TaskGroup
            if self._orig_anyio_trio_aenter is not None:
                cls.__aenter__ = self._orig_anyio_trio_aenter
            if self._orig_anyio_trio_aexit is not None:
                cls.__aexit__ = self._orig_anyio_trio_aexit
        self._hooked_anyio_trio_mod = None


TRIO_ANYIO_DISPATCHER = _TrioAnyioHookDispatcher()
