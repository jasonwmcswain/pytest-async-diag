"""Loop-affinity root-cause analysis and hygiene report formatters."""

from __future__ import annotations

import inspect
from typing import Any

import pytest

from pytest_async_diag.tracker import AsyncLifecycleTracker, LoopRecord, TestHygieneReport

_LOOP_ERROR_PATTERNS = (
    "attached to a different loop",
    "bound to a different event loop",
    "event loop is closed",
    "no running event loop",
    "no current event loop",
)


def is_loop_lifecycle_error(exc: BaseException) -> bool:
    """Return True if `exc` is an asyncio event-loop affinity or closed-loop RuntimeError."""
    if not isinstance(exc, RuntimeError):
        return False
    msg = str(exc).lower()
    return any(pat in msg for pat in _LOOP_ERROR_PATTERNS)


def _item_fixture_keys(item: pytest.Item) -> set[tuple[str, str, str]] | None:
    """Resolve exact `(name, scope, location)` keys for fixtures bound to `item`."""
    fixtureinfo: Any = getattr(item, "_fixtureinfo", None)
    if fixtureinfo is None:
        return None
    name2defs: dict[str, Any] = getattr(fixtureinfo, "name2fixturedefs", {})
    if not name2defs:
        return None

    keys: set[tuple[str, str, str]] = set()
    for fname in getattr(item, "fixturenames", ()):
        defs = name2defs.get(fname)
        if not defs:
            continue
        fdef = defs[-1]
        try:
            src = inspect.getsourcefile(fdef.func) or "<unknown>"
            _, lineno = inspect.getsourcelines(fdef.func)
            loc = f"{src}:{lineno}"
        except Exception:
            loc = "<unknown>"
        keys.add((fname, str(fdef.scope), loc))
    return keys


def diagnose_loop_error(
    item: pytest.Item,
    exc: BaseException,
    tracker: AsyncLifecycleTracker,
    config: pytest.Config,
) -> str:
    """Produce a root-cause report mapping loop-affinity or closed-loop failures to fixtures."""
    lines: list[str] = [
        f"Error: {type(exc).__name__}: {exc}",
        "",
    ]

    test_loop_ids = tracker.test_loops.get(item.nodeid, [])
    active_loop_id = test_loop_ids[-1] if test_loop_ids else None
    active_rec: LoopRecord | None = (
        tracker.loops.get(active_loop_id) if active_loop_id is not None else None
    )

    if active_rec is not None:
        status = "CLOSED" if active_rec.is_closed else "open"
        lines.append(f"Test '{item.name}' ran on: {active_rec.label} [{status}]")
    else:
        lines.append(f"Test '{item.name}' had NO active asyncio event loop recorded.")

    fixture_names = set(getattr(item, "fixturenames", ()))
    exact_keys = _item_fixture_keys(item)

    mismatches: list[tuple[str, str, str, LoopRecord]] = []
    closed_fixtures: list[tuple[str, str, str, LoopRecord]] = []
    matched_fixtures: list[tuple[str, str, str, LoopRecord]] = []

    for key, (floop_id, _fframe) in tracker.fixture_loops.items():
        fname, fscope, floc = key
        if fname not in fixture_names:
            continue
        if exact_keys is not None and key not in exact_keys:
            continue
        frec = tracker.loops.get(floop_id)
        if frec is None:
            continue
        if frec.is_closed:
            closed_fixtures.append((fname, fscope, floc, frec))
        if active_loop_id is not None and floop_id != active_loop_id:
            mismatches.append((fname, fscope, floc, frec))
        else:
            matched_fixtures.append((fname, fscope, floc, frec))

    if mismatches:
        lines.append("")
        lines.append("Detected Loop-Affinity Mismatch(es):")
        for fname, fscope, loc, frec in mismatches:
            lines.append(
                f"  - Fixture '{fname}' (scope={fscope!r}, {loc}) initialized on "
                f"{frec.label}, but test ran on {active_rec.label if active_rec else 'unknown'}."
            )

    if closed_fixtures:
        lines.append("")
        lines.append("Prematurely Closed Event Loop(s):")
        for fname, fscope, loc, frec in closed_fixtures:
            closer = (
                f"{frec.closed_by.kind} '{frec.closed_by.name}'"
                if frec.closed_by
                else "unknown scope"
            )
            lines.append(
                f"  - {frec.label} used by fixture '{fname}' (scope={fscope!r}, {loc}) "
                f"was closed during {closer}."
            )

    if matched_fixtures and not mismatches and not closed_fixtures:
        lines.append("")
        lines.append("Related Fixture Loops:")
        for fname, fscope, loc, frec in matched_fixtures:
            lines.append(f"  - Fixture '{fname}' (scope={fscope!r}, {loc}) -> {frec.label}")

    lines.append("")
    lines.append("Suggested Fix:")
    has_asyncio = config.pluginmanager.hasplugin("asyncio")
    has_anyio = config.pluginmanager.hasplugin("anyio")

    if mismatches:
        target_scope = mismatches[0][1]
        if has_asyncio:
            lines.extend(
                [
                    f"  Option 1 (test-level): @pytest.mark.asyncio(loop_scope={target_scope!r})",
                    "  Option 2 (project-wide in pyproject.toml):",
                    "    [tool.pytest.ini_options]",
                    f'    asyncio_default_test_loop_scope = "{target_scope}"',
                    f'    asyncio_default_fixture_loop_scope = "{target_scope}"',
                ]
            )
        elif has_anyio:
            lines.extend(
                [
                    f"  Pin an '{target_scope}'-scoped anyio_backend fixture in conftest.py:",
                    f"    @pytest.fixture(scope={target_scope!r})",
                    "    def anyio_backend():",
                    "        return 'asyncio'",
                ]
            )
        else:
            lines.append(
                "  Ensure the fixture and test execute on the same event loop instance "
                "or instantiate loop-bound primitives inside the test's running loop."
            )
    elif "no running event loop" in str(exc).lower():
        lines.append(
            "  Ensure this test is marked as async (@pytest.mark.asyncio or @pytest.mark.anyio) "
            "or do not call asyncio.get_running_loop() / create loop-bound objects at import time."
        )
    else:
        lines.append(
            "  Ensure async clients/pools are closed inside their own fixture teardown before "
            "the scoped event loop shuts down."
        )

    return "\n".join(lines)


def format_hygiene_report(report: TestHygieneReport) -> str:
    """Format all hygiene findings (tasks, coros, asyncgens, scopes, resources, stalls)."""
    sections: list[str] = [f"Async lifecycle hygiene violation(s) in {report.nodeid}:"]

    if report.leaked_tasks:
        sections.append(f"\n[Leaked Background Tasks: {len(report.leaked_tasks)}]")
        for idx, task_ev in enumerate(report.leaked_tasks, 1):
            backend_tag = f" [{task_ev.backend}]" if task_ev.backend != "asyncio" else ""
            sections.append(
                f"  {idx}. Task {task_ev.task_name!r} ({task_ev.coro_name}){backend_tag}"
                f" — state: {task_ev.state}"
            )
            if task_ev.stack:
                sections.append("     Created at:")
                for frame in task_ev.stack[-4:]:
                    sections.append(f"       {frame}")

    if report.unclosed_task_groups:
        sections.append(
            f"\n[Unclosed Structured-Concurrency Scopes: {len(report.unclosed_task_groups)}]"
        )
        for idx, tg_ev in enumerate(report.unclosed_task_groups, 1):
            sections.append(
                f"  {idx}. {tg_ev.kind} {tg_ev.name!r} [{tg_ev.backend}] "
                "was entered but never exited."
            )
            if tg_ev.stack:
                sections.append("     Entered at:")
                for frame in tg_ev.stack[-4:]:
                    sections.append(f"       {frame}")

    if report.unawaited_coros:
        sections.append(f"\n[Unawaited Coroutines: {len(report.unawaited_coros)}]")
        for idx, coro_ev in enumerate(report.unawaited_coros, 1):
            sections.append(f"  {idx}. {coro_ev.message} ({coro_ev.filename}:{coro_ev.lineno})")

    if report.unclosed_asyncgens:
        sections.append(f"\n[Unclosed Async Generators: {len(report.unclosed_asyncgens)}]")
        for idx, agen_ev in enumerate(report.unclosed_asyncgens, 1):
            sections.append(
                f"  {idx}. Async generator '{agen_ev.name}' was never exhausted "
                "or closed via aclose()."
            )

    if report.unclosed_resources:
        sections.append(f"\n[Unclosed Transports & Sockets: {len(report.unclosed_resources)}]")
        for idx, res_ev in enumerate(report.unclosed_resources, 1):
            sections.append(f"  {idx}. [{res_ev.kind}] {res_ev.name}: {res_ev.detail}")
            if res_ev.stack:
                sections.append("     Created at:")
                for frame in res_ev.stack[-4:]:
                    sections.append(f"       {frame}")

    if report.slow_callbacks:
        sections.append(f"\n[Blocking Event-Loop Callbacks: {len(report.slow_callbacks)}]")
        for idx, slow_ev in enumerate(report.slow_callbacks, 1):
            backend_tag = f" [{slow_ev.backend}]" if slow_ev.backend != "asyncio" else ""
            sections.append(
                f"  {idx}. {slow_ev.callback}{backend_tag} stalled the event loop for "
                f"{slow_ev.duration_ms:.1f} ms."
            )

    sections.append(
        "\nTo suppress selectively, decorate the test with "
        "@pytest.mark.async_diag(allow_leaked_tasks=True) or adjust slow_callback_ms."
    )
    return "\n".join(sections)
