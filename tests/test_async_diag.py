from __future__ import annotations

import pytest

pytest_plugins = ["pytester"]


def test_detects_leaked_background_task(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(
        """
        import asyncio

        def test_leaks_task():
            async def main():
                async def orphan():
                    await asyncio.sleep(60)
                asyncio.create_task(orphan(), name="orphan-worker")

            asyncio.run(main())
        """
    )
    result = pytester.runpytest()
    result.assert_outcomes(failed=1)
    result.stdout.fnmatch_lines(
        [
            "*Leaked Background Tasks: 1*",
            "*orphan-worker*orphan*pending*",
        ]
    )


def test_allows_leaked_task_with_marker(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(
        """
        import asyncio
        import pytest

        @pytest.mark.async_diag(allow_leaked_tasks=True)
        def test_marker_opt_out():
            async def main():
                asyncio.create_task(asyncio.sleep(60))
            asyncio.run(main())
        """
    )
    result = pytester.runpytest()
    result.assert_outcomes(passed=1)


def test_allows_leaked_task_via_runtime_fixture_and_ignore_pattern(
    pytester: pytest.Pytester,
) -> None:
    pytester.makepyfile(
        """
        import asyncio
        import pytest

        def test_runtime_opt_out(async_diag):
            async_diag.allow_leaked_tasks()
            async def main():
                asyncio.create_task(asyncio.sleep(60))
            asyncio.run(main())

        @pytest.mark.async_diag(ignore_tasks="bg-heartbeat-*")
        def test_single_string_ignore_pattern():
            async def main():
                asyncio.create_task(asyncio.sleep(60), name="bg-heartbeat-1")
            asyncio.run(main())
        """
    )
    result = pytester.runpytest()
    result.assert_outcomes(passed=2)


def test_detects_blocking_event_loop_callback(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(
        """
        import asyncio
        import time

        def test_blocks_loop():
            async def main():
                time.sleep(0.08)
            asyncio.run(main())
        """
    )
    result = pytester.runpytest("--async-diag-slow-ms=40")
    result.assert_outcomes(failed=1)
    result.stdout.fnmatch_lines(["*Blocking Event-Loop Callbacks: 1*"])


def test_detects_unawaited_coroutine(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(
        """
        async def forgotten():
            return 42

        def test_unawaited():
            forgotten()  # missing await
        """
    )
    result = pytester.runpytest()
    result.assert_outcomes(failed=1)
    result.stdout.fnmatch_lines(["*Unawaited Coroutines: 1*", "*forgotten*was never awaited*"])


def test_unawaited_coroutine_respects_pytest_warns(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(
        """
        import pytest

        async def forgotten():
            return 42

        def test_expected_warning():
            with pytest.warns(RuntimeWarning, match="was never awaited"):
                forgotten()
        """
    )
    result = pytester.runpytest()
    result.assert_outcomes(passed=1)


def test_detects_unclosed_async_generator(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(
        """
        import asyncio

        async def stream():
            yield 1
            yield 2

        def test_unclosed_agen():
            async def main():
                gen = stream()
                assert await anext(gen) == 1
                # Never exhausted or closed via gen.aclose()
            asyncio.run(main())
        """
    )
    result = pytester.runpytest()
    result.assert_outcomes(failed=1)
    result.stdout.fnmatch_lines(["*Unclosed Async Generators: 1*", "*stream*"])
    assert "Leaked Background Tasks" not in result.stdout.str()


def test_closed_and_exhausted_async_generators_pass(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(
        """
        import asyncio

        async def stream():
            yield 1
            yield 2

        def test_exhausted_agen():
            async def main():
                items = [x async for x in stream()]
                assert items == [1, 2]
            asyncio.run(main())

        def test_explicitly_closed_agen():
            async def main():
                gen = stream()
                assert await anext(gen) == 1
                await gen.aclose()
            asyncio.run(main())
        """
    )
    result = pytester.runpytest()
    result.assert_outcomes(passed=2)


def test_diagnoses_loop_affinity_mismatch(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(
        """
        import asyncio
        import pytest

        @pytest.fixture(scope="module")
        def session_lock():
            loop = asyncio.new_event_loop()
            async def make():
                return asyncio.Lock()
            lock = loop.run_until_complete(make())
            yield lock
            loop.close()

        def test_wrong_loop(session_lock):
            async def use_lock():
                # Simulate loop-bound object mismatch error
                raise RuntimeError(
                    "<asyncio.locks.Lock object> is bound to a different event loop"
                )
            asyncio.run(use_lock())
        """
    )
    result = pytester.runpytest("-p", "no:asyncio", "-p", "no:anyio")
    result.assert_outcomes(failed=1)
    result.stdout.fnmatch_lines(
        [
            "*Async Event-Loop Diagnostic*",
            "*Detected Loop-Affinity Mismatch(es):*",
            "*Fixture 'session_lock' (scope='module'*initialized on Loop #1*"
            "but test ran on Loop #2*",
        ]
    )


def test_real_pytest_asyncio_loop_mismatch_and_session_fixture_task(
    pytester: pytest.Pytester,
) -> None:
    pytester.makepyfile(
        """
        import asyncio
        import pytest
        import pytest_asyncio

        @pytest_asyncio.fixture(scope="module", loop_scope="module")
        async def bg_service():
            # Background task owned by a module fixture must NOT be blamed on tests
            task = asyncio.create_task(asyncio.sleep(60), name="module-server")
            yield task
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

        @pytest.mark.asyncio(loop_scope="module")
        async def test_uses_module_service_cleanly(bg_service):
            await asyncio.sleep(0)
            assert not bg_service.done()
        """
    )
    result = pytester.runpytest()
    result.assert_outcomes(passed=1)


def test_cancellation_safety_injection(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(
        """
        import asyncio

        def test_cancellation_safe_passes(async_diag):
            cleaned = True

            async def well_behaved():
                nonlocal cleaned
                cleaned = False
                try:
                    await asyncio.sleep(0)
                    await asyncio.sleep(0)
                    return "ok"
                finally:
                    cleaned = True

            async def main():
                rep = await async_diag.assert_cancellation_safe(
                    well_behaved,
                    invariant=lambda: _assert(cleaned, "resource leaked"),
                )
                assert rep.checkpoints_tested == 2
                assert rep.cancelled_cleanly == 2
                assert rep.completed_result == "ok"

            asyncio.run(main())

        def test_cancellation_swallow_fails(async_diag):
            async def buggy_swallower():
                try:
                    await asyncio.sleep(0)
                except asyncio.CancelledError:
                    return "swallowed!"

            async def main():
                await async_diag.assert_cancellation_safe(buggy_swallower)

            asyncio.run(main())

        def _assert(cond: bool, msg: str) -> None:
            assert cond, msg
        """
    )
    result = pytester.runpytest()
    result.assert_outcomes(passed=1, failed=1)
    assert "CancelledError was swallowed at await checkpoint(s): [1]" in result.stdout.str()


def test_mode_off_with_per_test_strict_opt_in(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(
        """
        import asyncio
        import pytest

        def test_unmonitored_leak():
            async def main():
                asyncio.create_task(asyncio.sleep(60))
            asyncio.run(main())

        @pytest.mark.async_diag(mode="strict")
        def test_opted_in_leak():
            async def main():
                asyncio.create_task(asyncio.sleep(60), name="opted-in-orphan")
            asyncio.run(main())
        """
    )
    result = pytester.runpytest("--async-diag-mode=off")
    result.assert_outcomes(passed=1, failed=1)
    result.stdout.fnmatch_lines(["*opted-in-orphan*"])


def test_warn_mode_emits_warning_without_failing(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(
        """
        import asyncio

        def test_warns_on_leak():
            async def main():
                asyncio.create_task(asyncio.sleep(60), name="warn-orphan")
            asyncio.run(main())
        """
    )
    result = pytester.runpytest("--async-diag-mode=warn")
    result.assert_outcomes(passed=1, warnings=1)
    result.stdout.fnmatch_lines(["*warn-orphan*"])


def test_unknown_marker_kwarg_raises_usage_error(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(
        """
        import pytest

        @pytest.mark.async_diag(allow_leak=True)
        def test_typo():
            pass
        """
    )
    result = pytester.runpytest()
    assert result.ret != 0
    combined = result.stdout.str() + result.stderr.str()
    assert "Unknown @pytest.mark.async_diag keyword argument" in combined


def test_conflict_audits_ad001_ad002_ad003_ad004(pytester: pytest.Pytester) -> None:
    # AD001: Dual auto-mode collision + --async-diag-fail-on-conflict
    pytester.makepyfile(test_dummy="def test_ok(): pass\n")
    r1 = pytester.runpytest(
        "--asyncio-mode=auto", "--anyio-mode=auto", "--async-diag-fail-on-conflict"
    )
    assert r1.ret == pytest.ExitCode.USAGE_ERROR
    assert "AD001" in r1.stderr.str() + r1.stdout.str()

    # AD002: Fixture loop scope wider than test loop scope
    pytester.makeini(
        """
        [pytest]
        asyncio_default_fixture_loop_scope = session
        asyncio_default_test_loop_scope = function
        """
    )
    r2 = pytester.runpytest()
    r2.assert_outcomes(passed=1)
    assert "AD002" in r2.stdout.str()

    # AD004: Legacy event_loop fixture on pytest-asyncio >= 1.0 with --async-diag-fail-on-conflict
    pytester.makepyfile(
        test_legacy="""
        import pytest

        @pytest.mark.asyncio
        async def test_old(event_loop):
            pass
        """
    )
    r4 = pytester.runpytest("test_legacy.py", "--async-diag-fail-on-conflict")
    assert r4.ret == pytest.ExitCode.USAGE_ERROR
    assert "AD004" in r4.stderr.str() + r4.stdout.str()


def test_conflict_ad003_respects_anyio_backend_override(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(
        test_anyio_unpinned="""
        import pytest

        @pytest.mark.anyio
        async def test_ping():
            assert True
        """
    )
    r_warn = pytester.runpytest("test_anyio_unpinned.py")
    assert "AD003" in r_warn.stdout.str()

    pytester.makeconftest(
        """
        import pytest

        @pytest.fixture(scope="session")
        def anyio_backend():
            return "asyncio"
        """
    )
    r_pinned = pytester.runpytest("test_anyio_unpinned.py")
    r_pinned.assert_outcomes(passed=1)
    assert "AD003" not in r_pinned.stdout.str()


def test_cancellation_detects_leaked_task_and_failed_invariant(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(
        """
        import asyncio

        def test_leaks_on_cancel(async_diag):
            async def leaks_child():
                asyncio.create_task(asyncio.sleep(60), name="cancel-orphan")
                await asyncio.sleep(0)

            async def main():
                await async_diag.assert_cancellation_safe(leaks_child)

            asyncio.run(main())

        def test_broken_invariant_on_cancel(async_diag):
            acquired = False

            async def forgets_finally():
                nonlocal acquired
                acquired = True
                await asyncio.sleep(0)
                acquired = False

            async def check():
                assert not acquired, "lock still held!"

            async def main():
                await async_diag.assert_cancellation_safe(forgets_finally, invariant=check)

            asyncio.run(main())

        def test_allow_swallow_passes(async_diag):
            async def intentional_swallow():
                try:
                    await asyncio.sleep(0)
                except asyncio.CancelledError:
                    return "recovered"

            async def main():
                rep = await async_diag.assert_cancellation_safe(
                    intentional_swallow, allow_swallow=True
                )
                assert rep.checkpoints_tested == 1
                assert rep.swallowed_at_steps == []

            asyncio.run(main())
        """
    )
    result = pytester.runpytest()
    result.assert_outcomes(passed=1, failed=2)
    out = result.stdout.str()
    assert "Background tasks leaked after cancellation" in out
    assert "cancel-orphan" in out
    assert "Cleanup invariant failed after cancellation" in out
    assert "lock still held!" in out


def test_diagnoses_closed_loop_and_no_running_loop(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(
        """
        import asyncio
        import pytest

        @pytest.fixture(scope="module")
        def closed_client():
            loop = asyncio.new_event_loop()
            async def init():
                return "client"
            c = loop.run_until_complete(init())
            loop.close()
            return c

        def test_closed_loop_error(closed_client):
            raise RuntimeError("Event loop is closed")

        def test_no_running_loop_error():
            asyncio.get_running_loop()
        """
    )
    result = pytester.runpytest("-p", "no:asyncio", "-p", "no:anyio")
    result.assert_outcomes(failed=2)
    out = result.stdout.str()
    assert "Prematurely Closed Event Loop(s):" in out
    assert "closed_client" in out
    assert "Ensure this test is marked as async" in out


def test_invalid_cli_options_rejected(pytester: pytest.Pytester) -> None:
    pytester.makepyfile("def test_noop(): pass\n")
    r = pytester.runpytest("--async-diag-slow-ms=-5")
    assert r.ret == pytest.ExitCode.USAGE_ERROR
    assert "Invalid async_diag_slow_callback_ms" in r.stderr.str() + r.stdout.str()

