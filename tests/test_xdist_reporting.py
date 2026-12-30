from __future__ import annotations

import json
from pathlib import Path

import pytest

pytest_plugins = ["pytester"]


def test_json_and_ctrf_reports_single_process(pytester: pytest.Pytester, tmp_path: Path) -> None:
    pytester.makepyfile(
        """
        import asyncio
        import pytest

        def test_clean_async():
            async def main():
                await asyncio.sleep(0)
            asyncio.run(main())

        def test_leaks_task_for_report():
            async def main():
                asyncio.create_task(asyncio.sleep(60), name="ci-orphan")
            asyncio.run(main())

        @pytest.mark.skip(reason="not applicable")
        def test_skipped_case():
            pass
        """
    )
    json_out = tmp_path / "reports" / "async_diag.json"
    ctrf_out = tmp_path / "reports" / "ctrf.json"

    result = pytester.runpytest(
        f"--async-diag-json={json_out}",
        f"--async-diag-ctrf={ctrf_out}",
    )
    result.assert_outcomes(passed=1, failed=1, skipped=1)

    assert json_out.exists()
    data = json.loads(json_out.read_text(encoding="utf-8"))
    assert data["schema_version"] == "1.0"
    assert data["tool"]["name"] == "pytest-async-diag"
    assert data["summary"]["tests"] == 3
    assert data["summary"]["passed"] == 1
    assert data["summary"]["failed"] == 1
    assert data["summary"]["skipped"] == 1
    assert data["summary"]["leaked_tasks"] == 1

    leaked_entry = next(
        t for t in data["tests"] if t["nodeid"].endswith("test_leaks_task_for_report")
    )
    assert leaked_entry["status"] == "failed"
    assert leaked_entry["hygiene"]["leaked_tasks"][0]["task_name"] == "ci-orphan"

    assert ctrf_out.exists()
    ctrf = json.loads(ctrf_out.read_text(encoding="utf-8"))
    assert ctrf["reportFormat"] == "CTRF"
    assert ctrf["specVersion"] == "0.0.0"
    res = ctrf["results"]
    assert res["tool"]["name"] == "pytest-async-diag"
    assert res["summary"]["tests"] == 3
    assert res["summary"]["passed"] == 1
    assert res["summary"]["failed"] == 1
    assert res["summary"]["skipped"] == 1
    assert isinstance(res["summary"]["start"], int)
    assert isinstance(res["summary"]["stop"], int)
    assert res["summary"]["stop"] >= res["summary"]["start"]
    assert res["extra"]["async_diag"]["hygiene_summary"]["leaked_tasks"] == 1

    ctrf_leaked = next(t for t in res["tests"] if t["name"].endswith("test_leaks_task_for_report"))
    assert ctrf_leaked["status"] == "failed"
    assert ctrf_leaked["extra"]["async_diag"]["leaked_tasks"][0]["task_name"] == "ci-orphan"


def test_xdist_parallel_workers_aggregate_hygiene_and_reports(
    pytester: pytest.Pytester, tmp_path: Path
) -> None:
    pytester.makepyfile(
        """
        import asyncio

        def test_worker_pass_1():
            async def main():
                await asyncio.sleep(0)
            asyncio.run(main())

        def test_worker_pass_2():
            async def main():
                await asyncio.sleep(0)
            asyncio.run(main())

        def test_worker_leak_1():
            async def main():
                asyncio.create_task(asyncio.sleep(60), name="xdist-orphan-1")
            asyncio.run(main())

        def test_worker_leak_2():
            async def main():
                asyncio.create_task(asyncio.sleep(60), name="xdist-orphan-2")
            asyncio.run(main())
        """
    )
    json_out = tmp_path / "xdist_diag.json"
    ctrf_out = tmp_path / "xdist_ctrf.json"

    # Use runpytest_subprocess so xdist spawns real worker processes cleanly
    result = pytester.runpytest_subprocess(
        "-n",
        "2",
        f"--async-diag-json={json_out}",
        f"--async-diag-ctrf={ctrf_out}",
    )
    result.assert_outcomes(passed=2, failed=2)

    # Controller terminal summary must show aggregated count across workers
    result.stdout.fnmatch_lines(
        [
            "*pytest-async-diag: Hygiene Summary*",
            "*Leaked tasks: 2*",
        ]
    )

    assert json_out.exists()
    data = json.loads(json_out.read_text(encoding="utf-8"))
    assert data["summary"]["tests"] == 4
    assert data["summary"]["passed"] == 2
    assert data["summary"]["failed"] == 2
    assert data["summary"]["leaked_tasks"] == 2
    assert len(data["xdist_workers"]) >= 1

    leaked_names = {
        ev["task_name"]
        for t in data["tests"]
        for ev in t.get("hygiene", {}).get("leaked_tasks", [])
    }
    assert leaked_names == {"xdist-orphan-1", "xdist-orphan-2"}

    assert ctrf_out.exists()
    ctrf = json.loads(ctrf_out.read_text(encoding="utf-8"))
    assert ctrf["reportFormat"] == "CTRF"
    assert ctrf["results"]["summary"]["tests"] == 4
    assert ctrf["results"]["summary"]["passed"] == 2
    assert ctrf["results"]["summary"]["failed"] == 2
    assert ctrf["results"]["extra"]["async_diag"]["hygiene_summary"]["leaked_tasks"] == 2
