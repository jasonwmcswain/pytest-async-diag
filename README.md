# `pytest-async-diag`

[![CI](https://github.com/jasonwmcswain/pytest-async-diag/actions/workflows/ci.yml/badge.svg)](https://github.com/jasonwmcswain/pytest-async-diag/actions/workflows/ci.yml)
[![Publish to PyPI](https://github.com/jasonwmcswain/pytest-async-diag/actions/workflows/publish.yml/badge.svg)](https://github.com/jasonwmcswain/pytest-async-diag/actions/workflows/publish.yml)
[![PyPI version](https://img.shields.io/pypi/v/pytest-async-diag)](https://pypi.org/project/pytest-async-diag/)
[![Python Versions](https://img.shields.io/badge/python-3.10%20%7C%203.11%20%7C%203.12%20%7C%203.13-blue)](https://pypi.org/project/pytest-async-diag/)
[![Pytest Compatibility](https://img.shields.io/badge/pytest-%3E%3D8.0%20(8%20%26%209%2B)-blue)](https://docs.pytest.org/)
[![License](https://img.shields.io/badge/license-Apache--2.0-green)](LICENSE)

<!-- METRICS-BADGES:START -->
[![Coverage](https://img.shields.io/badge/coverage-90.4%25-brightgreen)](https://github.com/jasonwmcswain/pytest-async-diag/actions/workflows/ci.yml)
[![Pass Rate](https://img.shields.io/badge/pass%20rate-100%25-brightgreen)](https://github.com/jasonwmcswain/pytest-async-diag/actions/workflows/ci.yml)
[![Tests](https://img.shields.io/badge/tests-33%20passed-brightgreen)](https://github.com/jasonwmcswain/pytest-async-diag/actions/workflows/ci.yml)
<!-- METRICS-BADGES:END -->
[![Type Check](https://img.shields.io/badge/mypy-strict-blue)](https://github.com/jasonwmcswain/pytest-async-diag/actions/workflows/ci.yml)
[![Code Style & Security](https://img.shields.io/badge/ruff-lint%20%2B%20bandit-261230?logo=ruff)](https://github.com/jasonwmcswain/pytest-async-diag/actions/workflows/ci.yml)
[![Typing](https://img.shields.io/badge/typing-PEP%20561-blue)](src/pytest_async_diag/py.typed)
[![Runtime Dependencies](https://img.shields.io/badge/runtime%20deps-pytest%20only-brightgreen)](pyproject.toml)
[![CI Reporting](https://img.shields.io/badge/CTRF-compliant-blue)](https://ctrf.io/)
[![Parallelism](https://img.shields.io/badge/pytest--xdist-compatible-brightgreen)](https://pytest-xdist.readthedocs.io/)

**Unified async lifecycle hygiene, event-loop diagnostics, structured-concurrency leak tracking, HTTP/socket leak detection, and deterministic cancellation fault injection for `pytest` 8/9+ (Python 3.10+).**

`pytest-async-diag` does **not** replace `pytest-asyncio`, `anyio`, or `trio`. Instead, it wraps cleanly around your existing async test runner via pluggy hooks and lightweight runtime instrumentation — with **zero dependencies beyond `pytest>=8.0`** — to catch the hardest bugs in Python async test suites before they cause flaky CI hangs or production leaks.

---

## Why `pytest-async-diag`?

Async Python test suites routinely fail with cryptic errors or silent leaks that take hours to diagnose:

- **`RuntimeError: Task got Future attached to a different loop`** or **`RuntimeError: Event loop is closed`** — pinpoints the exact fixture name, scope, file/line, and event loop mismatch, and prints the copy-pasteable `pyproject.toml` or `@pytest.mark.asyncio(loop_scope=...)` fix.
- **`pytest-asyncio` vs. `anyio` configuration collisions** — audits dual auto-mode collisions (`AD001`), fixture/test loop scope mismatches (`AD002`), unintended transitive `trio` backend runs (`AD003`), and removed `event_loop` fixture usage on `pytest-asyncio >= 1.0` (`AD004`).
- **Leaked background tasks (`asyncio`, `Trio`, `AnyIO`)** — catches orphaned `asyncio.create_task()` and Trio/AnyIO shared-nursery tasks with filtered creation tracebacks, safely excludes long-lived session/module fixture services, and cancels leaked asyncio tasks before they hang CI.
- **Unclosed structured-concurrency scopes** — flags AnyIO `TaskGroup` and Trio `Nursery` objects entered without exit.
- **Unawaited coroutines & unclosed async generators** — attributes `RuntimeWarning: coroutine '...' was never awaited` and unclosed async generators (`aclose()` never called) directly to the offending test.
- **Unclosed `aiohttp`, `httpx`, `asyncio.Server`, and raw socket leaks** — detects unclosed `aiohttp.ClientSession`, `aiohttp.TCPConnector`, `httpx.AsyncClient`, `httpx.AsyncHTTPTransport`, `asyncio.Server`, and raw `socket.socket` handles with exact creation stacks.
- **Blocking synchronous calls on the event loop** — flags `time.sleep()`, sync I/O, or CPU stalls exceeding `slow_callback_ms` across both `asyncio` (`Handle._run`) and `Trio` (`trio.abc.Instrument`).
- **Deterministic cancellation fault injection** — exposes the `async_diag` fixture to cancel your coroutine at **every `await` checkpoint** (`1..N`) to verify cleanup invariants and catch swallowed `asyncio.CancelledError` bugs.
- **`pytest-xdist` parallel execution & CI reporting** — aggregates hygiene metrics and conflicts across parallel workers (`-n auto`) and writes structured **JSON** and spec-compliant **CTRF (Common Test Report Format)** reports.

## Safety & Verification Guarantees

Every push and pull request is verified in [GitHub Actions CI](https://github.com/jasonwmcswain/pytest-async-diag/actions/workflows/ci.yml):

- **Enforced coverage floor (`>=90%`):** Measured from interpreter start via `coverage.py` across the full end-to-end `pytester` suite (`90.4%` line coverage, `100%` pass rate).
- **Cross-version matrix:** Tested against Python `3.10`, `3.11`, `3.12`, and `3.13` as well as `pytest 8.x` and latest `pytest 9.x`, plus real `pytest-asyncio>=1.0`, `anyio`, `trio`, `aiohttp`, `httpx`, and `pytest-xdist` subprocess workers.
- **Static & security checks:** Strict `mypy` type checking (`strict = true`), PEP 561 `py.typed` marker, `ruff` linting, and `flake8-bandit` (`S`) security rules.
- **Zero extra runtime dependencies:** Uses Python's standard library and `pytest>=8.0` only — verified via isolated wheel smoke testing with zero optional packages installed.
- **Trusted PyPI Publishing & distribution checks:** Built with `hatchling`, validated with `twine check --strict`, and published via GitHub OIDC Trusted Publishing ([publish.yml](.github/workflows/publish.yml)).
- **Spec-compliant CI telemetry:** Exports schema-versioned JSON and [CTRF](https://ctrf.io/) reports aggregated cleanly on the `pytest-xdist` controller without worker file races.

---

## Installation

```bash
pip install pytest-async-diag
```

Or with `uv`:

```bash
uv add --dev pytest-async-diag
```

The plugin registers automatically via the `pytest11` entry point (`async_diag`). No imports or `conftest.py` edits are required.

---

## Quick Start

```bash
# Strict mode is enabled by default — fails tests on async hygiene violations
pytest

# Gradual adoption: emit warnings without failing existing CI suites
pytest --async-diag-mode=warn

# Tighten blocking event-loop stall detection to 50 ms
pytest --async-diag-slow-ms=50

# Abort the session immediately on error-severity async plugin conflicts (AD001 / AD004)
pytest --async-diag-fail-on-conflict

# Run in parallel with pytest-xdist and export JSON + CTRF CI reports
pytest -n auto \
  --async-diag-json=reports/async-diag.json \
  --async-diag-ctrf=reports/ctrf-report.json
```

---

## Core Capabilities

### 1. Event-Loop Affinity & Closed-Loop Root-Cause Attribution

When a test mixes a session- or module-scoped async database pool with a function-scoped test loop under `pytest-asyncio` or `anyio`, `pytest-async-diag` appends a root-cause diagnostic section directly beneath the traceback:

```text
---------------------- Async Event-Loop Diagnostic ----------------------
Error: RuntimeError: Task got Future attached to a different loop

Test 'test_create_order' ran on: Loop #2 (0x7f9a1c402110) [open]

Detected Loop-Affinity Mismatch(es):
  - Fixture 'db_pool' (scope='session', tests/conftest.py:18) initialized on Loop #1 (0x7f9a1c3f8a90), but test ran on Loop #2 (0x7f9a1c402110).

Suggested Fix:
  Option 1 (test-level): @pytest.mark.asyncio(loop_scope='session')
  Option 2 (project-wide in pyproject.toml):
    [tool.pytest.ini_options]
    asyncio_default_test_loop_scope = "session"
    asyncio_default_fixture_loop_scope = "session"
```

### 2. Startup & Collection Plugin Conflict Auditing

| Code | Severity | What It Catches | Remediation |
|---|---|---|---|
| `AD001` | `error` | Both `pytest-asyncio` (`asyncio_mode="auto"`) and `anyio` (`anyio_mode="auto"`) active simultaneously | Keep only one async plugin in `auto` mode |
| `AD002` | `warning` | `asyncio_default_fixture_loop_scope` wider than `asyncio_default_test_loop_scope` | Align `asyncio_default_test_loop_scope` with fixture loop scope |
| `AD003` | `warning` | `@pytest.mark.anyio` tests collected while `trio` is installed and no `anyio_backend` fixture pins `asyncio` | Pin `anyio_backend` in root `conftest.py` if Trio is unintended |
| `AD004` | `error` | Legacy `event_loop` fixture requested on `pytest-asyncio >= 1.0` (where it was removed) | Use `asyncio.get_running_loop()` and `@pytest.mark.asyncio(loop_scope=...)` |

Pass `--async-diag-fail-on-conflict` (or set `async_diag_fail_on_conflict = true`) to fail fast on `error`-severity findings.

### 3. Per-Test Async Hygiene Enforcement

- **Leaked background tasks**: Detects pending `asyncio.Task` objects created during a test (with filtered creation tracebacks) and cancels them cleanly after recording. Uses `ContextVar` attribution so background tasks legitimately spawned by session/module fixtures are never falsely blamed on tests.
- **Unawaited coroutines**: Forces a fast gen-0 `gc.collect(0)` during test call teardown and attributes `RuntimeWarning: coroutine '...' was never awaited` to the exact test while respecting `pytest.warns(...)` and warning filters.
- **Unclosed async generators**: Hooks `BaseEventLoop` asyncgen hooks and chains `sys.set_asyncgen_hooks` to flag async generators that were iterated but never exhausted or closed via `await gen.aclose()`.
- **Event-loop blocking stalls**: Times `asyncio.Handle._run` and Trio task steps (`trio.abc.Instrument.before_task_step` / `after_task_step`) to flag synchronous calls that stall the loop past `slow_callback_ms` (default: `100.0 ms`).

### 4. Native Trio & AnyIO Structured-Concurrency Tracking

Works out of the box whenever `trio` or `anyio` is imported — zero extra dependencies required:

- **Trio blocking-step detection**: Automatically attaches a `trio.abc.Instrument` to `trio.run()` and `trio.lowlevel.start_guest_run()` (used by AnyIO's Trio test runner).
- **Shared nursery / `TaskGroup` leak detection**: Detects background tasks spawned by a test into a session- or module-scoped Trio nursery or AnyIO `TaskGroup` that are still running after the test returns.
- **Unclosed scope detection**: Flags AnyIO `TaskGroup` or Trio `Nursery` objects manually entered via `__aenter__()` and never exited via `__aexit__()`.

### 5. Unclosed `aiohttp`, `httpx`, `asyncio.Server`, and Socket Leak Detection

Automatically hooks HTTP client libraries lazily when imported — catching leaks even if the object was garbage-collected before test teardown:

- `aiohttp.ClientSession` and standalone `aiohttp.BaseConnector` (`TCPConnector`, `UnixConnector`)
- `httpx.AsyncClient` and standalone `httpx.AsyncHTTPTransport`
- `asyncio.start_server()` / `loop.create_server()` servers still serving at test exit
- User-allocated `socket.socket` handles (plus `ResourceWarning` fallback for unclosed transports/sockets)

### 6. Deterministic Cancellation Fault Injection (`async_diag` Fixture)

Verify that critical async workflows clean up locks, transactions, and child tasks no matter which `await` point is cancelled:

```python
import asyncio
import pytest


@pytest.mark.asyncio
async def test_checkout_is_cancellation_safe(async_diag):
    lock_held = False

    async def checkout():
        nonlocal lock_held
        lock_held = True
        try:
            await asyncio.sleep(0)  # Checkpoint 1
            await asyncio.sleep(0)  # Checkpoint 2
            return "confirmed"
        finally:
            lock_held = False

    report = await async_diag.assert_cancellation_safe(
        checkout,
        invariant=lambda: _check(not lock_held, "lock leaked on cancellation"),
    )
    assert report.checkpoints_tested == 2
    assert report.cancelled_cleanly == 2
    assert report.completed_result == "confirmed"


def _check(cond: bool, msg: str) -> None:
    assert cond, msg
```

`assert_cancellation_safe()` exhaustively injects `asyncio.CancelledError` at checkpoint `1, 2, ..., N` until natural completion and fails if:
1. `CancelledError` is swallowed (unless `allow_swallow=True`),
2. Any background tasks are leaked after a cancelled attempt, or
3. `invariant()` (sync or async) raises an error after cleanup.

### 7. `pytest-xdist` Parallel Compatibility & JSON / CTRF CI Reports

Under `pytest -n auto`, each worker attaches JSON-serializable hygiene telemetry to `report.user_properties` and forwards collection conflicts via `workeroutput`. Only the controller renders the aggregated terminal summary and writes CI report files — eliminating duplicate banners and file race conditions.

- **Structured JSON (`--async-diag-json=PATH`)**: Full machine-readable report with `conflicts`, per-category `summary`, `xdist_workers`, and per-test `hygiene` payloads.
- **CTRF (`--async-diag-ctrf=PATH`)**: Spec-compliant [Common Test Report Format](https://ctrf.io/) JSON (`reportFormat: "CTRF"`) with async-diag telemetry embedded under `results.extra.async_diag` and `results.tests[*].extra.async_diag` for GitHub Actions summaries, PR comments, and test dashboards.

---

## Configuration Reference

### CLI Options

| Flag | Default | Description |
|---|---|---|
| `--async-diag-mode={off,warn,strict}` | `strict` | Enforcement mode (`off`, `warn`, or `strict`) |
| `--async-diag-slow-ms=FLOAT` | `100.0` | Threshold in ms to flag blocking callbacks (`0` disables) |
| `--async-diag-no-cancel-leaks` | `False` | Report leaked asyncio tasks without auto-cancelling them |
| `--async-diag-fail-on-conflict` | `False` | Abort session on error-severity plugin conflicts (`AD001`, `AD004`) |
| `--async-diag-json=PATH` | unset | Write structured JSON diagnostic report to `PATH` |
| `--async-diag-ctrf=PATH` | unset | Write CTRF JSON test report to `PATH` |

### `pyproject.toml` INI Options

```toml
[tool.pytest.ini_options]
async_diag_mode = "strict"                    # "off" | "warn" | "strict"
async_diag_slow_callback_ms = "100.0"         # 0 disables stall detection
async_diag_detect_leaked_tasks = true
async_diag_cancel_leaked_tasks = true
async_diag_detect_unawaited_coros = true
async_diag_detect_unclosed_asyncgens = true
async_diag_detect_unclosed_resources = true   # aiohttp / httpx / servers / sockets
async_diag_detect_trio_anyio_leaks = true     # Trio tasks & AnyIO/Trio task groups
async_diag_coro_origin_depth = "10"           # sys.set_coroutine_origin_tracking_depth
async_diag_check_conflicts = true
async_diag_fail_on_conflict = false
async_diag_ignore_tasks = [
    "heartbeat-*",
    "*.background_metrics",
]
async_diag_json_report = ""                   # Optional default JSON output path
async_diag_ctrf_report = ""                   # Optional default CTRF output path
```

### Per-Test Marker Overrides (`@pytest.mark.async_diag`)

```python
import pytest

@pytest.mark.async_diag(disabled=True)
def test_skip_all_diagnostics(): ...

@pytest.mark.async_diag(mode="warn", slow_callback_ms=250)
def test_allow_slower_step(): ...

@pytest.mark.async_diag(allow_leaked_tasks=True)
def test_intentional_background_task(): ...

@pytest.mark.async_diag(allow_unclosed_resources=True)
def test_intentional_open_client(): ...

@pytest.mark.async_diag(ignore_tasks=["metrics-*", "Cache.refresh"])
def test_ignore_specific_tasks(): ...
```

Supported marker keyword arguments:
- `mode`: `"off" | "warn" | "strict"` (also allows opting individual tests **in** when global `async_diag_mode = "off"`)
- `disabled`: `bool`
- `allow_leaked_tasks`: `bool`
- `cancel_leaked_tasks`: `bool`
- `allow_unawaited_coros`: `bool`
- `allow_unclosed_asyncgens`: `bool`
- `allow_unclosed_resources`: `bool`
- `allow_unclosed_task_groups`: `bool`
- `slow_callback_ms`: `float`
- `ignore_tasks`: `str | Sequence[str]`

Runtime opt-outs are also available on the `async_diag` fixture:
- `async_diag.allow_leaked_tasks()`
- `async_diag.allow_unclosed_resources()`

---

## Architecture & Design Decisions

| Module | Responsibility |
|---|---|
| `pytest_async_diag.config` | CLI flags, `pyproject.toml` INI options, and validated `@pytest.mark.async_diag` overrides |
| `pytest_async_diag.conflicts` | Startup & collection auditor for `pytest-asyncio` / `anyio` / `trio` conflicts (`AD001`–`AD004`) |
| `pytest_async_diag.tracker` | Single-layer global hook dispatcher, ContextVar-scoped loop registry, task factory wrapper, handle stall timer, and asyncgen hooks |
| `pytest_async_diag.trio_anyio` | Lazy `trio.abc.Instrument` and AnyIO/Trio `TaskGroup` / `Nursery` scope lifecycle tracker |
| `pytest_async_diag.resources` | Lazy weakref + close-hook tracker for `aiohttp`, `httpx`, `asyncio.Server`, and raw sockets |
| `pytest_async_diag.diagnostics` | Loop-mismatch root-cause analyzer, tailored remediation generator, and hygiene formatters |
| `pytest_async_diag.fault_injection` | `AsyncDiagController` fixture (`async_diag`) and checkpoint-level cancellation fuzzer |
| `pytest_async_diag.reporting` | `pytest-xdist` controller/worker bridge and JSON / CTRF CI report writers |
| `pytest_async_diag.plugin` | Pytest hook implementations tying lifecycle tracking to reports and terminal summaries |

Key architectural guarantees:
1. **ContextVar Attribution Over Thread-Locals**: `asyncio.create_task()` copies the active `contextvars.Context`, so child tasks spawned indirectly by a session-scoped server fixture inherit their fixture origin and are never falsely blamed on unrelated tests.
2. **Single-Layer Ref-Counted Hook Dispatch**: Global hooks are installed once and routed exclusively to the topmost active tracker, guaranteeing zero wrapper stacking and full isolation for nested in-process `pytester` sessions.
3. **Zero Optional-Dependency Bloat**: `trio`, `anyio`, `aiohttp`, `httpx`, and `pytest-xdist` are all lazily detected via `sys.modules` and `pluginmanager` — installing `pytest-async-diag` only pulls `pytest>=8.0`.

---

## FAQ

**Does `pytest-async-diag` replace `pytest-asyncio` or `anyio`?**
No. Keep using `pytest-asyncio`, `anyio`, `trio`, or raw `asyncio.run()`. `pytest-async-diag` layers diagnostics and hygiene checks on top of whichever runner you already use.

**How do I adopt `pytest-async-diag` on a large existing codebase?**
Start with `async_diag_mode = "warn"` in `pyproject.toml` (or `--async-diag-mode=warn` in CI) alongside `--async-diag-json=report.json` to audit leaks without breaking builds, or set `async_diag_mode = "off"` globally and opt in per test/module with `@pytest.mark.async_diag(mode="strict")`.

**Does it work with `uvloop`?**
Yes. `pytest-async-diag` instruments `asyncio.Runner.run` in addition to `BaseEventLoop` so non-stdlib loop implementations like `uvloop` receive loop registration and leaked-task detection.

---

## Development

```bash
git clone https://github.com/jasonwmcswain/pytest-async-diag.git
cd pytest-async-diag
uv venv && uv pip install -e ".[dev]"
pytest
ruff check src tests
mypy src
```

## License

Apache License 2.0 — see [LICENSE](LICENSE).
