"""Startup and collection-time conflict auditing for async pytest plugins."""

from __future__ import annotations

import importlib.metadata
import importlib.util
from dataclasses import dataclass
from typing import Any, Literal

import pytest

_SCOPE_RANK = {
    "function": 1,
    "class": 2,
    "module": 3,
    "package": 4,
    "session": 5,
}


@dataclass(frozen=True)
class ConflictFinding:
    """A detected configuration conflict or migration hazard between async pytest plugins."""

    code: str
    severity: Literal["error", "warning"]
    summary: str
    remediation: str

    def to_dict(self) -> dict[str, str]:
        return {
            "code": self.code,
            "severity": self.severity,
            "summary": self.summary,
            "remediation": self.remediation,
        }


def _safe_getini(config: pytest.Config, name: str, default: object = None) -> object:
    try:
        return config.getini(name)
    except (ValueError, KeyError):
        return default


def _safe_getoption(config: pytest.Config, name: str, default: object = None) -> object:
    try:
        val = config.getoption(name)
        return default if val is None else val
    except (ValueError, AttributeError):
        return default


def _parse_major_version(dist_name: str) -> int | None:
    try:
        raw = importlib.metadata.version(dist_name)
        return int(raw.split(".", 1)[0])
    except Exception:
        return None


def audit_async_plugins(config: pytest.Config) -> list[ConflictFinding]:
    """Detect startup misconfigurations and plugin collisions across asyncio/anyio."""
    pm = config.pluginmanager
    has_asyncio = pm.hasplugin("asyncio")
    has_anyio = pm.hasplugin("anyio")
    findings: list[ConflictFinding] = []

    asyncio_mode = str(
        _safe_getoption(config, "--asyncio-mode")
        or _safe_getini(config, "asyncio_mode", "strict")
    ).lower()
    anyio_mode = str(
        _safe_getoption(config, "--anyio-mode")
        or _safe_getini(config, "anyio_mode", "strict")
    ).lower()

    # AD001: Dual auto-mode collision between pytest-asyncio and anyio
    if has_asyncio and has_anyio and asyncio_mode == "auto" and anyio_mode == "auto":
        findings.append(
            ConflictFinding(
                code="AD001",
                severity="error",
                summary=(
                    "Both pytest-asyncio (asyncio_mode='auto') and anyio "
                    "(anyio_mode='auto') are active simultaneously; both plugins "
                    "attempt to own unmarked async tests."
                ),
                remediation=(
                    "Keep only one plugin in auto mode in pyproject.toml:\n"
                    "  [tool.pytest.ini_options]\n"
                    '  asyncio_mode = "strict"  # or remove anyio_mode = "auto"'
                ),
            )
        )

    # AD002: Fixture loop scope wider than test loop scope in pytest-asyncio
    if has_asyncio:
        fix_scope = str(
            _safe_getini(config, "asyncio_default_fixture_loop_scope", "") or ""
        ).lower()
        test_scope = str(
            _safe_getini(config, "asyncio_default_test_loop_scope", "function") or "function"
        ).lower()
        if (
            fix_scope in _SCOPE_RANK
            and test_scope in _SCOPE_RANK
            and _SCOPE_RANK[fix_scope] > _SCOPE_RANK[test_scope]
        ):
            findings.append(
                ConflictFinding(
                    code="AD002",
                    severity="warning",
                    summary=(
                        f"asyncio_default_fixture_loop_scope='{fix_scope}' is wider than "
                        f"asyncio_default_test_loop_scope='{test_scope}'. Sharing loop-bound "
                        "objects (pools, locks, queues) between fixtures and tests will raise "
                        "'attached to a different loop'."
                    ),
                    remediation=(
                        "Align loop scopes in pyproject.toml:\n"
                        "  [tool.pytest.ini_options]\n"
                        f'  asyncio_default_test_loop_scope = "{fix_scope}"'
                    ),
                )
            )

    return findings


def _is_anyio_backend_overridden(item: pytest.Item) -> bool:
    """Return True if the item resolves `anyio_backend` to a user-defined fixture."""
    fixtureinfo: Any = getattr(item, "_fixtureinfo", None)
    if fixtureinfo is None:
        return False
    name2defs: dict[str, Any] = getattr(fixtureinfo, "name2fixturedefs", {})
    defs = name2defs.get("anyio_backend")
    if not defs:
        return False
    active_def = defs[-1]
    func = getattr(active_def, "func", None)
    module = getattr(func, "__module__", "")
    return module != "anyio.pytest_plugin"


def audit_anyio_trio_trap(
    config: pytest.Config, items: list[pytest.Item]
) -> list[ConflictFinding]:
    """Detect AD003: active anyio tests parametrized over trio without an explicit pin."""
    if not config.pluginmanager.hasplugin("anyio"):
        return []
    if importlib.util.find_spec("trio") is None:
        return []
    if _safe_getoption(config, "--anyio-backends"):
        return []

    unpinned_anyio_items = [
        item
        for item in items
        if "anyio_backend" in getattr(item, "fixturenames", ())
        and not _is_anyio_backend_overridden(item)
    ]
    if not unpinned_anyio_items:
        return []

    return [
        ConflictFinding(
            code="AD003",
            severity="warning",
            summary=(
                "anyio plugin is active and 'trio' is installed in this environment. "
                "Because no user-defined 'anyio_backend' fixture pins 'asyncio', "
                "@pytest.mark.anyio tests will also execute against trio."
            ),
            remediation=(
                "Pin the backend in your root conftest.py if trio is unintended:\n"
                "  @pytest.fixture(scope='session')\n"
                "  def anyio_backend():\n"
                "      return 'asyncio'"
            ),
        )
    ]


def audit_deprecated_event_loop_fixture(
    config: pytest.Config, items: list[pytest.Item]
) -> list[ConflictFinding]:
    """Flag legacy `event_loop` fixture requests on pytest-asyncio >= 1.0."""
    if not config.pluginmanager.hasplugin("asyncio"):
        return []
    major = _parse_major_version("pytest-asyncio")
    if major is None or major < 1:
        return []

    affected = [
        item.nodeid
        for item in items
        if "event_loop" in getattr(item, "fixturenames", ())
    ]
    if not affected:
        return []

    sample = ", ".join(affected[:3])
    extra = f" (+{len(affected) - 3} more)" if len(affected) > 3 else ""
    return [
        ConflictFinding(
            code="AD004",
            severity="error",
            summary=(
                f"pytest-asyncio {major}.x removed the 'event_loop' fixture, "
                f"but it is still requested by: {sample}{extra}"
            ),
            remediation=(
                "Replace the 'event_loop' fixture parameter with asyncio.get_running_loop() "
                "and configure loop lifetime via @pytest.mark.asyncio(loop_scope='...')."
            ),
        )
    ]
