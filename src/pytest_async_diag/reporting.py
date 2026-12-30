"""pytest-xdist worker/controller aggregation and JSON / CTRF CI report generation."""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

from pytest_async_diag.config import AsyncDiagConfig
from pytest_async_diag.conflicts import ConflictFinding

_USER_PROP_KEY = "async_diag"
_WORKER_ID_PROP_KEY = "async_diag_worker"


def is_xdist_worker(config: pytest.Config) -> bool:
    """Return True when running inside a pytest-xdist worker process."""
    return hasattr(config, "workerinput")


def xdist_worker_id(config: pytest.Config) -> str | None:
    """Return the pytest-xdist worker ID (e.g. 'gw0'), or None on controller/single-process."""
    workerinput = getattr(config, "workerinput", None)
    if isinstance(workerinput, dict):
        wid = workerinput.get("workerid")
        return str(wid) if wid is not None else None
    return None


@dataclass
class RecordedTestEntry:
    """Aggregated outcome and async-diag telemetry for a single test nodeid."""

    nodeid: str
    file_path: str = ""
    status: str = "other"
    duration_ms: float = 0.0
    message: str | None = None
    trace: str | None = None
    worker_id: str | None = None
    hygiene: dict[str, Any] = field(default_factory=dict)


class SessionReportCollector:
    """Collects test outcomes and async-diag findings across single-process or xdist runs."""

    def __init__(self, diag_config: AsyncDiagConfig, tool_version: str) -> None:
        self.diag_config = diag_config
        self.tool_version = tool_version
        self.start_ms: int = int(time.time() * 1000)
        self.stop_ms: int | None = None
        self.entries: dict[str, RecordedTestEntry] = {}
        self.conflicts: list[dict[str, str]] = []
        self._conflict_keys: set[tuple[str, str]] = set()
        self.workers: set[str] = set()

    def mark_started(self) -> None:
        self.start_ms = int(time.time() * 1000)

    def add_conflicts(self, findings: list[ConflictFinding] | list[dict[str, str]]) -> None:
        for item in findings:
            payload = item.to_dict() if isinstance(item, ConflictFinding) else dict(item)
            key = (payload.get("code", ""), payload.get("summary", ""))
            if key not in self._conflict_keys:
                self._conflict_keys.add(key)
                self.conflicts.append(payload)

    def record_report(self, report: pytest.TestReport) -> None:
        """Ingest a `pytest.TestReport` (from local runner or xdist worker)."""
        nodeid = report.nodeid
        entry = self.entries.get(nodeid)
        if entry is None:
            fspath = str(getattr(report, "fspath", "") or "")
            if not fspath and "::" in nodeid:
                fspath = nodeid.split("::", 1)[0]
            entry = RecordedTestEntry(nodeid=nodeid, file_path=fspath)
            self.entries[nodeid] = entry

        entry.duration_ms += float(getattr(report, "duration", 0.0) or 0.0) * 1000.0

        # Extract worker ID and async_diag payload from user_properties
        for prop_key, prop_val in getattr(report, "user_properties", ()):
            if prop_key == _WORKER_ID_PROP_KEY and isinstance(prop_val, str):
                entry.worker_id = prop_val
                self.workers.add(prop_val)
            elif prop_key == _USER_PROP_KEY and isinstance(prop_val, dict):
                self._merge_hygiene(entry.hygiene, prop_val)

        # Also inspect xdist report.node if attached on controller
        node_obj = getattr(report, "node", None)
        gateway_id = getattr(getattr(node_obj, "gateway", None), "id", None)
        if isinstance(gateway_id, str):
            entry.worker_id = gateway_id
            self.workers.add(gateway_id)

        when = report.when
        outcome = report.outcome
        if when == "setup":
            if outcome == "failed":
                entry.status = "failed"
                self._capture_failure_text(entry, report)
            elif outcome == "skipped":
                entry.status = "skipped"
        elif when == "call":
            if outcome == "passed" and entry.status != "failed":
                entry.status = "passed"
            elif outcome == "failed":
                entry.status = "failed"
                self._capture_failure_text(entry, report)
            elif outcome == "skipped" and entry.status != "failed":
                entry.status = "skipped"
        elif when == "teardown" and outcome == "failed":
            entry.status = "failed"
            if not entry.trace:
                self._capture_failure_text(entry, report)

    def _capture_failure_text(self, entry: RecordedTestEntry, report: pytest.TestReport) -> None:
        longreprtext = getattr(report, "longreprtext", "") or ""
        if longreprtext:
            entry.trace = longreprtext
            first_line = next(
                (line.strip() for line in longreprtext.splitlines() if line.strip()),
                "",
            )
            entry.message = first_line[:500] if first_line else None

    def _merge_hygiene(self, target: dict[str, Any], incoming: dict[str, Any]) -> None:
        list_keys = (
            "leaked_tasks",
            "slow_callbacks",
            "unclosed_asyncgens",
            "unawaited_coros",
            "unclosed_task_groups",
            "unclosed_resources",
        )
        for key in list_keys:
            items = incoming.get(key)
            if items:
                existing = target.setdefault(key, [])
                for ev in items:
                    if ev not in existing:
                        existing.append(ev)
        if incoming.get("loop_diagnostic"):
            target["loop_diagnostic"] = incoming["loop_diagnostic"]

    def hygiene_counts(self) -> dict[str, int]:
        counts = {
            "leaked_tasks": 0,
            "unawaited_coros": 0,
            "unclosed_asyncgens": 0,
            "slow_callbacks": 0,
            "unclosed_task_groups": 0,
            "unclosed_resources": 0,
            "loop_diagnostics": 0,
        }
        for entry in self.entries.values():
            h = entry.hygiene
            counts["leaked_tasks"] += len(h.get("leaked_tasks", ()))
            counts["unawaited_coros"] += len(h.get("unawaited_coros", ()))
            counts["unclosed_asyncgens"] += len(h.get("unclosed_asyncgens", ()))
            counts["slow_callbacks"] += len(h.get("slow_callbacks", ()))
            counts["unclosed_task_groups"] += len(h.get("unclosed_task_groups", ()))
            counts["unclosed_resources"] += len(h.get("unclosed_resources", ()))
            if h.get("loop_diagnostic"):
                counts["loop_diagnostics"] += 1
        return counts

    def _outcome_counts(self) -> dict[str, int]:
        passed = sum(1 for e in self.entries.values() if e.status == "passed")
        failed = sum(1 for e in self.entries.values() if e.status == "failed")
        skipped = sum(1 for e in self.entries.values() if e.status == "skipped")
        other = sum(
            1 for e in self.entries.values() if e.status not in ("passed", "failed", "skipped")
        )
        return {
            "tests": len(self.entries),
            "passed": passed,
            "failed": failed,
            "pending": 0,
            "skipped": skipped,
            "other": other,
        }

    def build_json_report(self) -> dict[str, Any]:
        """Build the structured pytest-async-diag JSON report payload."""
        outcomes = self._outcome_counts()
        hygiene = self.hygiene_counts()
        tests_list: list[dict[str, Any]] = []
        for entry in self.entries.values():
            rec: dict[str, Any] = {
                "nodeid": entry.nodeid,
                "status": entry.status,
                "duration_ms": round(entry.duration_ms, 2),
            }
            if entry.worker_id is not None:
                rec["worker_id"] = entry.worker_id
            if entry.hygiene:
                rec["hygiene"] = entry.hygiene
            tests_list.append(rec)

        return {
            "schema_version": "1.0",
            "tool": {
                "name": "pytest-async-diag",
                "version": self.tool_version,
            },
            "mode": self.diag_config.mode,
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "xdist_workers": sorted(self.workers),
            "conflicts": list(self.conflicts),
            "summary": {
                "tests": outcomes["tests"],
                "passed": outcomes["passed"],
                "failed": outcomes["failed"],
                "skipped": outcomes["skipped"],
                **hygiene,
            },
            "tests": tests_list,
        }

    def build_ctrf_report(self) -> dict[str, Any]:
        """Build a spec-compliant CTRF (Common Test Report Format) JSON payload."""
        stop_ms = self.stop_ms if self.stop_ms is not None else int(time.time() * 1000)
        outcomes = self._outcome_counts()
        hygiene = self.hygiene_counts()

        ctrf_tests: list[dict[str, Any]] = []
        for entry in self.entries.values():
            item: dict[str, Any] = {
                "name": entry.nodeid,
                "status": entry.status,
                "duration": int(round(entry.duration_ms)),
            }
            if entry.file_path:
                item["filePath"] = entry.file_path
            if entry.message:
                item["message"] = entry.message
            if entry.trace:
                item["trace"] = entry.trace
            if entry.hygiene or entry.worker_id:
                extra: dict[str, Any] = {}
                if entry.hygiene:
                    extra["async_diag"] = entry.hygiene
                if entry.worker_id:
                    extra["worker_id"] = entry.worker_id
                item["extra"] = extra
            ctrf_tests.append(item)

        return {
            "reportFormat": "CTRF",
            "specVersion": "0.0.0",
            "results": {
                "tool": {
                    "name": "pytest-async-diag",
                    "version": self.tool_version,
                },
                "summary": {
                    **outcomes,
                    "start": self.start_ms,
                    "stop": max(stop_ms, self.start_ms),
                },
                "tests": ctrf_tests,
                "extra": {
                    "async_diag": {
                        "mode": self.diag_config.mode,
                        "xdist_workers": sorted(self.workers),
                        "conflicts": list(self.conflicts),
                        "hygiene_summary": hygiene,
                    }
                },
            },
        }

    def write_reports(self) -> list[tuple[str, Path]]:
        """Write configured JSON and/or CTRF report files to disk."""
        self.stop_ms = int(time.time() * 1000)
        written: list[tuple[str, Path]] = []

        if self.diag_config.json_report_path:
            path = Path(self.diag_config.json_report_path)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(
                json.dumps(self.build_json_report(), indent=2) + "\n",
                encoding="utf-8",
            )
            written.append(("JSON", path))

        if self.diag_config.ctrf_report_path:
            path = Path(self.diag_config.ctrf_report_path)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(
                json.dumps(self.build_ctrf_report(), indent=2) + "\n",
                encoding="utf-8",
            )
            written.append(("CTRF", path))

        return written


class XdistControllerBridge:
    """Optional hook plugin registered only when pytest-xdist is active on the controller."""

    def __init__(self, collector: SessionReportCollector) -> None:
        self._collector = collector

    def pytest_testnodedown(self, node: Any, error: Any) -> None:
        workeroutput = getattr(node, "workeroutput", None)
        if isinstance(workeroutput, dict):
            worker_conflicts = workeroutput.get("async_diag_conflicts")
            if isinstance(worker_conflicts, list):
                self._collector.add_conflicts(worker_conflicts)
            wid = getattr(getattr(node, "gateway", None), "id", None)
            if isinstance(wid, str):
                self._collector.workers.add(wid)


def attach_report_properties(
    report: pytest.TestReport,
    config: pytest.Config,
    hygiene_payload: dict[str, Any] | None,
) -> None:
    """Attach JSON-serializable async-diag telemetry to `report.user_properties` for xdist/CI."""
    wid = xdist_worker_id(config)
    if wid is not None and not any(k == _WORKER_ID_PROP_KEY for k, _ in report.user_properties):
        report.user_properties.append((_WORKER_ID_PROP_KEY, wid))
    if hygiene_payload:
        # Replace any prior async_diag property on the same report to avoid duplication
        report.user_properties[:] = [
            (k, v) for k, v in report.user_properties if k != _USER_PROP_KEY
        ]
        report.user_properties.append((_USER_PROP_KEY, hygiene_payload))
