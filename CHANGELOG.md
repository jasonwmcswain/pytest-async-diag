# Changelog

All notable changes to `pytest-async-diag` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.0.1] - 2026-12-30

### Changed
- Graduated package to stable `1.0.1` (`Development Status :: 5 - Production/Stable`).
- Enabled `flake8-bandit` (`S`) security lint rules in `ruff` and enforced a `>=90%` coverage floor plus `pytest 8.x` / `9.x` matrix testing in CI.
- Updated `README.md` with comprehensive compliance, validation, coverage, security, typing, CTRF, and `pytest-xdist` badges and a **Safety & Verification Guarantees** section.

## [0.1.0] - 2026-12-30

### Added
- **Startup & Collection Plugin Conflict Auditing** (`AD001`–`AD004`): detects `pytest-asyncio` / `anyio` dual auto-mode collisions, mismatched fixture/test loop scopes, unpinned transitive `trio` backend runs, and legacy `event_loop` fixture usage on `pytest-asyncio >= 1.0`, with `--async-diag-fail-on-conflict`.
- **Event-Loop Affinity & Closed-Loop Root-Cause Attribution**: maps every fixture, test call, and teardown to the exact event loop instance and generates targeted `pyproject.toml` and marker remediation suggestions.
- **Per-Test Async Hygiene Enforcement**: detects leaked background `asyncio.Task` objects (with filtered creation tracebacks and safe auto-cancellation), unawaited coroutines, unclosed async generators, and blocking synchronous callbacks via `asyncio.Handle._run`.
- **Native Trio & AnyIO Structured-Concurrency Tracking**: attaches a `trio.abc.Instrument` for blocking step timing and leaked Trio tasks in shared nurseries, plus unclosed AnyIO `TaskGroup` and Trio `Nursery` detection.
- **Unclosed `aiohttp`, `httpx`, `asyncio.Server`, and Socket Leak Detection**: tracks unclosed `aiohttp.ClientSession`, `aiohttp.BaseConnector`, `httpx.AsyncClient`, `httpx.AsyncHTTPTransport`, `asyncio.Server`, and user-allocated `socket.socket` handles.
- **Deterministic Cancellation Fault Injection**: `async_diag` fixture with `assert_cancellation_safe()` to cancel coroutines at every `await` checkpoint, verify sync/async cleanup invariants, and detect swallowed `CancelledError` or post-cancellation leaked tasks.
- **`pytest-xdist` Compatibility & JSON / CTRF CI Reporting**: aggregates worker findings and conflicts onto the controller and exports structured JSON (`--async-diag-json`) and spec-compliant CTRF (`--async-diag-ctrf`) reports.
- **Full PEP 561 Typing (`py.typed`)** and Python 3.10–3.13 / `pytest` 8 & 9+ support.
