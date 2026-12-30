"""Pytest plugin hook implementations for pytest-async-diag."""

from __future__ import annotations

import gc
import inspect
import sys
import warnings
from collections.abc import Generator
from typing import Any, TextIO

import pytest

from pytest_async_diag import __version__
from pytest_async_diag.config import AsyncDiagConfig, resolve_item_config
from pytest_async_diag.conflicts import (
    ConflictFinding,
    audit_anyio_trio_trap,
    audit_async_plugins,
    audit_deprecated_event_loop_fixture,
)
from pytest_async_diag.diagnostics import (
    diagnose_loop_error,
    format_hygiene_report,
    is_loop_lifecycle_error,
)
from pytest_async_diag.fault_injection import AsyncDiagController
from pytest_async_diag.reporting import (
    SessionReportCollector,
    XdistControllerBridge,
    attach_report_properties,
    is_xdist_worker,
)
from pytest_async_diag.resources import RESOURCE_DISPATCHER
from pytest_async_diag.tracker import AsyncLifecycleTracker, ScopeFrame
from pytest_async_diag.trio_anyio import TRIO_ANYIO_DISPATCHER

_TRACKER_KEY = pytest.StashKey[AsyncLifecycleTracker]()
_CONFIG_KEY = pytest.StashKey[AsyncDiagConfig]()
_CONFLICTS_KEY = pytest.StashKey[list[ConflictFinding]]()
_ORIG_CORO_DEPTH_KEY = pytest.StashKey[int]()
_COLLECTOR_KEY = pytest.StashKey[SessionReportCollector]()
_XDIST_BRIDGE_KEY = pytest.StashKey[XdistControllerBridge]()

# Stack of active trackers to support nested in-process pytest sessions (e.g. pytester)
_ACTIVE_TRACKERS: list[AsyncLifecycleTracker] = []


def _get_active_tracker() -> AsyncLifecycleTracker | None:
    return _ACTIVE_TRACKERS[-1] if _ACTIVE_TRACKERS else None


def _raise_if_conflict_errors(cfg: AsyncDiagConfig, conflicts: list[ConflictFinding]) -> None:
    if not cfg.fail_on_conflict:
        return
    errors = [c for c in conflicts if c.severity == "error"]
    if errors:
        details = "\n\n".join(f"[{c.code}] {c.summary}\n{c.remediation}" for c in errors)
        raise pytest.UsageError(f"Async plugin conflict detected:\n\n{details}")


def pytest_addoption(parser: pytest.Parser) -> None:
    group = parser.getgroup("async-diag", "Unified async lifecycle & event-loop diagnostics")
    group.addoption(
        "--async-diag-mode",
        action="store",
        default=None,
        choices=("off", "warn", "strict"),
        help="Hygiene enforcement mode: off, warn, or strict (default: strict).",
    )
    group.addoption(
        "--async-diag-slow-ms",
        action="store",
        type=float,
        default=None,
        help="Threshold in milliseconds to flag blocking callbacks on the event loop (0 disables).",
    )
    group.addoption(
        "--async-diag-no-cancel-leaks",
        action="store_true",
        default=False,
        help="Report leaked background tasks without auto-cancelling them.",
    )
    group.addoption(
        "--async-diag-fail-on-conflict",
        action="store_true",
        default=False,
        help="Abort test session on error-severity async plugin conflicts.",
    )
    group.addoption(
        "--async-diag-json",
        action="store",
        default=None,
        metavar="PATH",
        help="Write a structured JSON diagnostic report to PATH.",
    )
    group.addoption(
        "--async-diag-ctrf",
        action="store",
        default=None,
        metavar="PATH",
        help="Write a CTRF (Common Test Report Format) JSON report to PATH.",
    )

    parser.addini("async_diag_mode", "off | warn | strict", default="strict")
    parser.addini(
        "async_diag_slow_callback_ms",
        "Milliseconds before flagging a blocking event-loop callback",
        default="100.0",
    )
    parser.addini(
        "async_diag_detect_leaked_tasks",
        "Detect pending asyncio/Trio tasks leaked by tests",
        type="bool",
        default=True,
    )
    parser.addini(
        "async_diag_cancel_leaked_tasks",
        "Automatically cancel leaked tasks after recording them",
        type="bool",
        default=True,
    )
    parser.addini(
        "async_diag_detect_unawaited_coros",
        "Detect unawaited coroutines created during tests",
        type="bool",
        default=True,
    )
    parser.addini(
        "async_diag_detect_unclosed_asyncgens",
        "Detect async generators not closed before test exit",
        type="bool",
        default=True,
    )
    parser.addini(
        "async_diag_detect_unclosed_resources",
        "Detect unclosed aiohttp/httpx sessions, transports, and sockets",
        type="bool",
        default=True,
    )
    parser.addini(
        "async_diag_detect_trio_anyio_leaks",
        "Detect leaked Trio tasks, slow Trio steps, and unclosed AnyIO/Trio task groups",
        type="bool",
        default=True,
    )
    parser.addini(
        "async_diag_coro_origin_depth",
        "Stack depth for sys.set_coroutine_origin_tracking_depth (0 disables)",
        default="10",
    )
    parser.addini(
        "async_diag_check_conflicts",
        "Audit async plugin configuration conflicts at startup",
        type="bool",
        default=True,
    )
    parser.addini(
        "async_diag_fail_on_conflict",
        "Fail session immediately on error-severity async plugin conflicts",
        type="bool",
        default=False,
    )
    parser.addini(
        "async_diag_ignore_tasks",
        "Glob patterns of task names or coroutine qualnames to ignore in leak checks",
        type="linelist",
        default=[],
    )
    parser.addini(
        "async_diag_json_report",
        "Optional output path for structured JSON diagnostics report",
        default="",
    )
    parser.addini(
        "async_diag_ctrf_report",
        "Optional output path for CTRF JSON report",
        default="",
    )


def _enable_tracker_if_needed(config: pytest.Config, tracker: AsyncLifecycleTracker) -> None:
    if tracker.is_installed:
        TRIO_ANYIO_DISPATCHER.ensure_hooks_installed()
        RESOURCE_DISPATCHER.ensure_hooks_installed()
        return
    diag_cfg = config.stash[_CONFIG_KEY]
    if diag_cfg.coro_origin_depth > 0 and _ORIG_CORO_DEPTH_KEY not in config.stash:
        config.stash[_ORIG_CORO_DEPTH_KEY] = sys.get_coroutine_origin_tracking_depth()
        sys.set_coroutine_origin_tracking_depth(diag_cfg.coro_origin_depth)
    tracker.install()
    TRIO_ANYIO_DISPATCHER.push(tracker)
    RESOURCE_DISPATCHER.push(tracker)


class _CollectorHookPlugin:
    """Config-scoped hook plugin forwarding pytest_runtest_logreport to SessionReportCollector."""

    def __init__(self, collector: SessionReportCollector) -> None:
        self._collector = collector

    def pytest_runtest_logreport(self, report: pytest.TestReport) -> None:
        self._collector.record_report(report)


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line(
        "markers",
        "async_diag(mode=..., allow_leaked_tasks=..., cancel_leaked_tasks=..., "
        "allow_unawaited_coros=..., allow_unclosed_asyncgens=..., "
        "allow_unclosed_resources=..., allow_unclosed_task_groups=..., "
        "slow_callback_ms=..., ignore_tasks=..., disabled=...): "
        "Configure per-test async lifecycle diagnostic behavior.",
    )

    diag_cfg = AsyncDiagConfig.from_pytest_config(config)
    config.stash[_CONFIG_KEY] = diag_cfg

    conflicts = audit_async_plugins(config) if diag_cfg.check_conflicts else []
    config.stash[_CONFLICTS_KEY] = conflicts
    _raise_if_conflict_errors(diag_cfg, conflicts)

    tracker = AsyncLifecycleTracker(diag_cfg)
    config.stash[_TRACKER_KEY] = tracker
    if diag_cfg.mode != "off":
        _enable_tracker_if_needed(config, tracker)

    if not is_xdist_worker(config):
        collector = SessionReportCollector(diag_cfg, tool_version=__version__)
        collector.add_conflicts(conflicts)
        config.stash[_COLLECTOR_KEY] = collector

        collector_plugin = _CollectorHookPlugin(collector)
        config.pluginmanager.register(collector_plugin, name="async_diag_collector")

        if config.pluginmanager.hasplugin("xdist"):
            bridge = XdistControllerBridge(collector)
            config.stash[_XDIST_BRIDGE_KEY] = bridge
            config.pluginmanager.register(bridge, name="async_diag_xdist_bridge")


def pytest_unconfigure(config: pytest.Config) -> None:
    collector_plugin = config.pluginmanager.get_plugin("async_diag_collector")
    if collector_plugin is not None:
        config.pluginmanager.unregister(collector_plugin)
    xdist_bridge = config.pluginmanager.get_plugin("async_diag_xdist_bridge")
    if xdist_bridge is not None:
        config.pluginmanager.unregister(xdist_bridge)

    tracker = config.stash.get(_TRACKER_KEY, None)
    if tracker is not None:
        RESOURCE_DISPATCHER.remove(tracker)
        TRIO_ANYIO_DISPATCHER.remove(tracker)
        tracker.uninstall()
    orig_depth = config.stash.get(_ORIG_CORO_DEPTH_KEY, None)
    if orig_depth is not None:
        sys.set_coroutine_origin_tracking_depth(orig_depth)


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    diag_cfg = config.stash.get(_CONFIG_KEY, None)
    tracker = config.stash.get(_TRACKER_KEY, None)
    if diag_cfg is None:
        return

    # If global mode is 'off', install tracker lazily if any test explicitly opts in
    if tracker is not None and not tracker.is_installed:
        for item in items:
            if resolve_item_config(diag_cfg, item).mode != "off":
                _enable_tracker_if_needed(config, tracker)
                break

    if not diag_cfg.check_conflicts:
        return

    new_conflicts: list[ConflictFinding] = []
    new_conflicts.extend(audit_anyio_trio_trap(config, items))
    new_conflicts.extend(audit_deprecated_event_loop_fixture(config, items))
    if new_conflicts:
        config.stash[_CONFLICTS_KEY].extend(new_conflicts)
        collector = config.stash.get(_COLLECTOR_KEY, None)
        if collector is not None:
            collector.add_conflicts(new_conflicts)
        _raise_if_conflict_errors(diag_cfg, new_conflicts)


def _fixture_location(fixturedef: pytest.FixtureDef[Any]) -> str:
    try:
        src = inspect.getsourcefile(fixturedef.func) or "<unknown>"
        _, lineno = inspect.getsourcelines(fixturedef.func)
        return f"{src}:{lineno}"
    except Exception:
        return "<unknown>"


@pytest.hookimpl(wrapper=True, tryfirst=True)
def pytest_fixture_setup(
    fixturedef: pytest.FixtureDef[Any],
    request: pytest.FixtureRequest,
) -> Generator[None, Any, Any]:
    tracker = request.config.stash.get(_TRACKER_KEY, None)
    if tracker is None or not tracker.is_installed:
        return (yield)

    TRIO_ANYIO_DISPATCHER.ensure_hooks_installed()
    RESOURCE_DISPATCHER.ensure_hooks_installed()

    frame = ScopeFrame(
        kind="fixture",
        name=fixturedef.argname,
        scope=fixturedef.scope,
        nodeid=request.node.nodeid,
        location=_fixture_location(fixturedef),
    )
    with tracker.scope_context(frame):
        return (yield)


@pytest.hookimpl(wrapper=True, tryfirst=True)
def pytest_runtest_call(item: pytest.Item) -> Generator[None, Any, Any]:
    tracker = item.config.stash.get(_TRACKER_KEY, None)
    base_cfg = item.config.stash.get(_CONFIG_KEY, None)
    if tracker is None or base_cfg is None:
        return (yield)

    item_cfg = resolve_item_config(base_cfg, item)
    tracker.set_item_config(item.nodeid, item_cfg)

    if item_cfg.mode == "off":
        return (yield)

    _enable_tracker_if_needed(item.config, tracker)

    path, lineno, _ = item.location
    frame = ScopeFrame(
        kind="test",
        name=item.name,
        scope="function",
        nodeid=item.nodeid,
        location=f"{path}:{(lineno or 0) + 1}",
    )

    # Observe uncaught warnings immediately during call + gen-0 GC while preserving pytest's own
    # warning capture (pytest_warning_recorded fires later at the end of pytest_runtest_protocol).
    prev_showwarning = warnings.showwarning

    def _observe_warning(
        message: Warning | str,
        category: type[Warning],
        filename: str,
        lineno: int,
        file: TextIO | None = None,
        line: str | None = None,
    ) -> None:
        msg_str = str(message)
        if issubclass(category, RuntimeWarning) and "was never awaited" in msg_str:
            tracker.record_unawaited_coro(
                nodeid=item.nodeid,
                message=msg_str,
                filename=filename,
                lineno=lineno,
            )
        elif issubclass(category, ResourceWarning):
            RESOURCE_DISPATCHER.record_resource_warning(
                tracker,
                nodeid=item.nodeid,
                message=msg_str,
                filename=filename,
                lineno=lineno,
            )
        prev_showwarning(message, category, filename, lineno, file, line)

    test_failed = False
    warnings.showwarning = _observe_warning
    try:
        with tracker.scope_context(frame):
            return (yield)
    except BaseException:
        test_failed = True
        raise
    finally:
        try:
            # Force collection of unawaited coroutines, asyncgens, and GC'd sockets
            if (
                item_cfg.detect_unawaited_coros
                or item_cfg.detect_unclosed_asyncgens
                or item_cfg.detect_unclosed_resources
            ):
                gc.collect(0)
            tracker.check_unclosed_asyncgens(item.nodeid)
            TRIO_ANYIO_DISPATCHER.check_test_leaks(tracker, item.nodeid)
            RESOURCE_DISPATCHER.check_test_resources(tracker, item.nodeid)
        finally:
            warnings.showwarning = prev_showwarning

        report = tracker.reports.get(item.nodeid)
        if report is not None and report.has_findings:
            msg = format_hygiene_report(report)
            if item_cfg.mode == "warn":
                warnings.warn(msg, UserWarning, stacklevel=1)
            elif item_cfg.mode == "strict" and not test_failed:
                pytest.fail(msg, pytrace=False)


@pytest.hookimpl(wrapper=True, tryfirst=True)
def pytest_runtest_teardown(
    item: pytest.Item, nextitem: pytest.Item | None
) -> Generator[None, Any, Any]:
    tracker = item.config.stash.get(_TRACKER_KEY, None)
    if tracker is None or not tracker.is_installed:
        return (yield)

    path, lineno, _ = item.location
    frame = ScopeFrame(
        kind="teardown",
        name=item.name,
        scope="function",
        nodeid=item.nodeid,
        location=f"{path}:{(lineno or 0) + 1}",
    )
    with tracker.scope_context(frame):
        return (yield)


def pytest_warning_recorded(
    warning_message: warnings.WarningMessage,
    when: str,
    nodeid: str,
    location: tuple[str, int, str] | None,
) -> None:
    if not nodeid or not isinstance(warning_message.message, RuntimeWarning):
        return
    msg = str(warning_message.message)
    if "was never awaited" not in msg:
        return

    tracker = _get_active_tracker()
    if tracker is not None:
        tracker.record_unawaited_coro(
            nodeid=nodeid,
            message=msg,
            filename=warning_message.filename,
            lineno=warning_message.lineno,
        )


@pytest.hookimpl(tryfirst=True)
def pytest_sessionstart(session: pytest.Session) -> None:
    tracker = session.config.stash.get(_TRACKER_KEY, None)
    if tracker is not None:
        _ACTIVE_TRACKERS.append(tracker)
    collector = session.config.stash.get(_COLLECTOR_KEY, None)
    if collector is not None:
        collector.mark_started()


def pytest_sessionfinish(session: pytest.Session, exitstatus: int) -> None:
    if is_xdist_worker(session.config):
        conflicts = session.config.stash.get(_CONFLICTS_KEY, [])
        workeroutput = getattr(session.config, "workeroutput", None)
        if isinstance(workeroutput, dict) and conflicts:
            workeroutput["async_diag_conflicts"] = [c.to_dict() for c in conflicts]

    tracker = session.config.stash.get(_TRACKER_KEY, None)
    if tracker is not None and tracker in _ACTIVE_TRACKERS:
        # Remove the topmost matching tracker (supports nested sessions cleanly)
        for idx in range(len(_ACTIVE_TRACKERS) - 1, -1, -1):
            if _ACTIVE_TRACKERS[idx] is tracker:
                _ACTIVE_TRACKERS.pop(idx)
                break


@pytest.hookimpl(wrapper=True)
def pytest_runtest_makereport(
    item: pytest.Item,
    call: pytest.CallInfo[Any],
) -> Generator[None, pytest.TestReport, pytest.TestReport]:
    report = yield
    tracker = item.config.stash.get(_TRACKER_KEY, None)
    if tracker is None:
        return report

    # Enrich loop-affinity / closed-loop tracebacks with exact fixture root-cause analysis
    if call.excinfo is not None and is_loop_lifecycle_error(call.excinfo.value):
        diag_text = diagnose_loop_error(item, call.excinfo.value, tracker, item.config)
        report.sections.append(("Async Event-Loop Diagnostic", diag_text))
        tracker.get_report(item.nodeid).loop_diagnostic = diag_text

    hygiene = tracker.reports.get(item.nodeid)

    # Attach hygiene findings as a section if the test already failed for another reason
    if report.failed and call.when == "call" and hygiene is not None and hygiene.has_findings:
        already_formatted = any(
            "Async lifecycle hygiene violation" in str(sec[1]) for sec in report.sections
        )
        if not already_formatted and "Async lifecycle hygiene violation" not in str(
            report.longrepr
        ):
            report.sections.append(
                ("Async Lifecycle Hygiene", format_hygiene_report(hygiene))
            )

    # Attach JSON-serializable telemetry to user_properties for xdist & JSON/CTRF aggregation
    payload: dict[str, Any] | None = None
    if (
        hygiene is not None
        and (hygiene.has_findings or hygiene.loop_diagnostic)
        and (call.when == "call" or hygiene.loop_diagnostic is not None)
    ):
        payload = hygiene.to_dict()
    attach_report_properties(report, item.config, payload)

    return report


def pytest_terminal_summary(
    terminalreporter: Any,
    exitstatus: int,
    config: pytest.Config,
) -> None:
    # Under pytest-xdist, only the controller writes the final summary & CI report files
    if is_xdist_worker(config):
        return

    collector = config.stash.get(_COLLECTOR_KEY, None)
    tracker = config.stash.get(_TRACKER_KEY, None)

    conflicts_dicts: list[dict[str, str]]
    if collector is not None:
        conflicts_dicts = list(collector.conflicts)
    else:
        conflicts_dicts = [c.to_dict() for c in config.stash.get(_CONFLICTS_KEY, [])]

    if conflicts_dicts:
        terminalreporter.write_sep("=", "pytest-async-diag: Plugin Configuration Audit")
        for c in conflicts_dicts:
            tag = "ERROR" if c["severity"] == "error" else "WARN"
            terminalreporter.write_line(f"[{tag} {c['code']}] {c['summary']}")
            for line in c["remediation"].splitlines():
                terminalreporter.write_line(f"  {line}")

    if collector is not None:
        counts = collector.hygiene_counts()
        leaked = counts["leaked_tasks"]
        unawaited = counts["unawaited_coros"]
        asyncgens = counts["unclosed_asyncgens"]
        slow = counts["slow_callbacks"]
        task_groups = counts["unclosed_task_groups"]
        resources = counts["unclosed_resources"]
    elif tracker is not None:
        leaked = sum(len(r.leaked_tasks) for r in tracker.reports.values())
        unawaited = sum(len(r.unawaited_coros) for r in tracker.reports.values())
        asyncgens = sum(len(r.unclosed_asyncgens) for r in tracker.reports.values())
        slow = sum(len(r.slow_callbacks) for r in tracker.reports.values())
        task_groups = sum(len(r.unclosed_task_groups) for r in tracker.reports.values())
        resources = sum(len(r.unclosed_resources) for r in tracker.reports.values())
    else:
        return

    if leaked or unawaited or asyncgens or slow or task_groups or resources:
        terminalreporter.write_sep("=", "pytest-async-diag: Hygiene Summary")
        parts = [
            f"Leaked tasks: {leaked}",
            f"Unawaited coroutines: {unawaited}",
            f"Unclosed async generators: {asyncgens}",
            f"Slow callbacks: {slow}",
        ]
        if task_groups:
            parts.append(f"Unclosed task groups: {task_groups}")
        if resources:
            parts.append(f"Unclosed resources: {resources}")
        terminalreporter.write_line(" | ".join(parts))

    if collector is not None:
        written = collector.write_reports()
        for fmt, path in written:
            terminalreporter.write_line(f"pytest-async-diag: wrote {fmt} report to {path}")


@pytest.fixture
def async_diag(request: pytest.FixtureRequest) -> AsyncDiagController:
    """Fixture providing cancellation fuzzing and per-test async diagnostic controls."""
    tracker = request.config.stash.get(_TRACKER_KEY, None)
    if tracker is None:
        tracker = AsyncLifecycleTracker(AsyncDiagConfig(mode="off"))
    return AsyncDiagController(nodeid=request.node.nodeid, tracker=tracker)
