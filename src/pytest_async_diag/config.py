"""Configuration parsing for pytest-async-diag CLI flags, INI options, and markers."""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Literal

import pytest

DiagMode = Literal["off", "warn", "strict"]

_VALID_MODES: tuple[DiagMode, ...] = ("off", "warn", "strict")
_ALLOWED_MARKER_KWARGS = frozenset(
    {
        "mode",
        "disabled",
        "allow_leaked_tasks",
        "cancel_leaked_tasks",
        "allow_unawaited_coros",
        "allow_unclosed_asyncgens",
        "allow_unclosed_resources",
        "allow_unclosed_task_groups",
        "slow_callback_ms",
        "ignore_tasks",
    }
)


def _validate_mode(mode: object, source: str) -> DiagMode:
    if mode == "off":
        return "off"
    if mode == "warn":
        return "warn"
    if mode == "strict":
        return "strict"
    raise pytest.UsageError(
        f"Invalid {source} {mode!r}; expected one of: off, warn, strict"
    )


@dataclass(frozen=True)
class AsyncDiagConfig:
    """Resolved diagnostic configuration for a pytest session or individual test item."""

    mode: DiagMode = "strict"
    detect_leaked_tasks: bool = True
    cancel_leaked_tasks: bool = True
    detect_unawaited_coros: bool = True
    detect_unclosed_asyncgens: bool = True
    detect_unclosed_resources: bool = True
    detect_trio_anyio_leaks: bool = True
    slow_callback_ms: float = 100.0
    coro_origin_depth: int = 10
    check_conflicts: bool = True
    fail_on_conflict: bool = False
    ignore_task_patterns: tuple[str, ...] = ()
    json_report_path: str | None = None
    ctrf_report_path: str | None = None

    @classmethod
    def from_pytest_config(cls, config: pytest.Config) -> AsyncDiagConfig:
        """Build an `AsyncDiagConfig` from pytest CLI options and INI settings."""
        raw_mode = config.getoption("--async-diag-mode") or config.getini("async_diag_mode")
        mode = _validate_mode(raw_mode, "async_diag_mode")

        slow_opt = config.getoption("--async-diag-slow-ms")
        slow_ms = (
            float(slow_opt)
            if slow_opt is not None
            else float(config.getini("async_diag_slow_callback_ms"))
        )
        if slow_ms < 0:
            raise pytest.UsageError(
                f"Invalid async_diag_slow_callback_ms {slow_ms!r}; expected >= 0"
            )

        coro_depth = int(config.getini("async_diag_coro_origin_depth"))
        if coro_depth < 0:
            raise pytest.UsageError(
                f"Invalid async_diag_coro_origin_depth {coro_depth!r}; expected >= 0"
            )

        no_cancel = bool(config.getoption("--async-diag-no-cancel-leaks"))
        cancel_leaks = (
            False if no_cancel else bool(config.getini("async_diag_cancel_leaked_tasks"))
        )

        fail_conflict = bool(config.getoption("--async-diag-fail-on-conflict")) or bool(
            config.getini("async_diag_fail_on_conflict")
        )

        ignore_patterns = tuple(
            p.strip() for p in config.getini("async_diag_ignore_tasks") if p.strip()
        )

        json_report = config.getoption("--async-diag-json") or (
            str(config.getini("async_diag_json_report")).strip() or None
        )
        ctrf_report = config.getoption("--async-diag-ctrf") or (
            str(config.getini("async_diag_ctrf_report")).strip() or None
        )

        return cls(
            mode=mode,
            detect_leaked_tasks=bool(config.getini("async_diag_detect_leaked_tasks")),
            cancel_leaked_tasks=cancel_leaks,
            detect_unawaited_coros=bool(config.getini("async_diag_detect_unawaited_coros")),
            detect_unclosed_asyncgens=bool(config.getini("async_diag_detect_unclosed_asyncgens")),
            detect_unclosed_resources=bool(config.getini("async_diag_detect_unclosed_resources")),
            detect_trio_anyio_leaks=bool(config.getini("async_diag_detect_trio_anyio_leaks")),
            slow_callback_ms=slow_ms,
            coro_origin_depth=coro_depth,
            check_conflicts=bool(config.getini("async_diag_check_conflicts")),
            fail_on_conflict=fail_conflict,
            ignore_task_patterns=ignore_patterns,
            json_report_path=json_report,
            ctrf_report_path=ctrf_report,
        )


def resolve_item_config(base: AsyncDiagConfig, item: pytest.Item) -> AsyncDiagConfig:
    """Apply per-test `@pytest.mark.async_diag(...)` overrides with validation."""
    marker = item.get_closest_marker("async_diag")
    if marker is None:
        return base

    kw = marker.kwargs
    unknown = set(kw) - _ALLOWED_MARKER_KWARGS
    if unknown:
        unknown_str = ", ".join(sorted(unknown))
        raise pytest.UsageError(
            f"Unknown @pytest.mark.async_diag keyword argument(s) on {item.nodeid}: {unknown_str}"
        )

    if kw.get("disabled", False):
        return replace(base, mode="off")

    updates: dict[str, object] = {}
    if "mode" in kw:
        updates["mode"] = _validate_mode(kw["mode"], "@pytest.mark.async_diag(mode=...)")
    if "allow_leaked_tasks" in kw:
        updates["detect_leaked_tasks"] = not bool(kw["allow_leaked_tasks"])
    if "cancel_leaked_tasks" in kw:
        updates["cancel_leaked_tasks"] = bool(kw["cancel_leaked_tasks"])
    if "allow_unawaited_coros" in kw:
        updates["detect_unawaited_coros"] = not bool(kw["allow_unawaited_coros"])
    if "allow_unclosed_asyncgens" in kw:
        updates["detect_unclosed_asyncgens"] = not bool(kw["allow_unclosed_asyncgens"])
    if "allow_unclosed_resources" in kw:
        updates["detect_unclosed_resources"] = not bool(kw["allow_unclosed_resources"])
    if "allow_unclosed_task_groups" in kw:
        updates["detect_trio_anyio_leaks"] = not bool(kw["allow_unclosed_task_groups"])
    if "slow_callback_ms" in kw:
        slow_ms = float(kw["slow_callback_ms"])
        if slow_ms < 0:
            raise pytest.UsageError(
                f"Invalid slow_callback_ms {slow_ms!r} on {item.nodeid}; expected >= 0"
            )
        updates["slow_callback_ms"] = slow_ms
    if "ignore_tasks" in kw:
        raw_patterns = kw["ignore_tasks"]
        if isinstance(raw_patterns, str):
            extra: tuple[str, ...] = (raw_patterns,)
        else:
            extra = tuple(str(p) for p in raw_patterns)
        updates["ignore_task_patterns"] = base.ignore_task_patterns + extra

    return replace(base, **updates)  # type: ignore[arg-type]
