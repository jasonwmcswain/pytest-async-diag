"""pytest-async-diag: Unified async lifecycle hygiene and diagnostics for pytest."""

from __future__ import annotations

from pytest_async_diag.config import AsyncDiagConfig, DiagMode
from pytest_async_diag.conflicts import ConflictFinding
from pytest_async_diag.fault_injection import AsyncDiagController, CancellationReport

__version__ = "0.1.0"

__all__ = [
    "AsyncDiagConfig",
    "AsyncDiagController",
    "CancellationReport",
    "ConflictFinding",
    "DiagMode",
    "__version__",
]
