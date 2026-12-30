from __future__ import annotations

import pytest

pytest_plugins = ["pytester"]


def test_trio_detects_blocking_task_step(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(
        """
        import time
        import trio

        def test_trio_slow_step():
            async def main():
                time.sleep(0.08)
                await trio.sleep(0)

            trio.run(main)
        """
    )
    result = pytester.runpytest("--async-diag-slow-ms=40")
    result.assert_outcomes(failed=1)
    result.stdout.fnmatch_lines(
        [
            "*Blocking Event-Loop Callbacks: 1*",
            "*TrioTask(*[trio]*stalled the event loop*",
        ]
    )


def test_anyio_trio_detects_leaked_task_in_shared_nursery(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(
        """
        import pytest
        import anyio

        @pytest.fixture(scope="module")
        def anyio_backend():
            return "trio"

        @pytest.fixture(scope="module")
        async def shared_tg():
            async with anyio.create_task_group() as tg:
                yield tg
                tg.cancel_scope.cancel()

        @pytest.mark.anyio
        async def test_leaks_trio_task_into_shared_tg(shared_tg):
            async def orphan_trio_worker():
                await anyio.sleep(60)

            shared_tg.start_soon(orphan_trio_worker)
            await anyio.sleep(0)
        """
    )
    result = pytester.runpytest()
    result.assert_outcomes(failed=1)
    result.stdout.fnmatch_lines(
        [
            "*Leaked Background Tasks: 1*",
            "*orphan_trio_worker*[trio]*",
        ]
    )


def test_anyio_trio_clean_structured_concurrency_passes(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(
        """
        import pytest
        import anyio

        @pytest.fixture(scope="module")
        def anyio_backend():
            return "trio"

        @pytest.fixture(scope="module")
        async def shared_service():
            async with anyio.create_task_group() as tg:
                async def fixture_server():
                    await anyio.sleep(60)

                tg.start_soon(fixture_server)
                yield tg
                tg.cancel_scope.cancel()

        @pytest.mark.anyio
        async def test_clean_trio_task_group(shared_service):
            done = False

            async def worker():
                nonlocal done
                await anyio.sleep(0)
                done = True

            async with anyio.create_task_group() as tg:
                tg.start_soon(worker)

            assert done
        """
    )
    result = pytester.runpytest()
    result.assert_outcomes(passed=1)


def test_anyio_asyncio_clean_and_leaked_task_in_shared_tg(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(
        """
        import pytest
        import anyio

        @pytest.fixture(scope="module")
        def anyio_backend():
            return "asyncio"

        @pytest.fixture(scope="module")
        async def shared_tg():
            async with anyio.create_task_group() as tg:
                yield tg
                tg.cancel_scope.cancel()

        @pytest.mark.anyio
        async def test_clean_anyio_asyncio():
            async with anyio.create_task_group() as tg:
                async def ok():
                    await anyio.sleep(0)
                tg.start_soon(ok)

        @pytest.mark.anyio
        async def test_leaked_anyio_asyncio(shared_tg):
            async def leaked_anyio_worker():
                await anyio.sleep(60)

            shared_tg.start_soon(leaked_anyio_worker)
            await anyio.sleep(0)
        """
    )
    result = pytester.runpytest()
    result.assert_outcomes(passed=1, failed=1)
    result.stdout.fnmatch_lines(["*Leaked Background Tasks: 1*", "*leaked_anyio_worker*"])


def test_detects_unclosed_anyio_task_group_manual_aenter(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(
        """
        import pytest
        import anyio

        @pytest.fixture(scope="module")
        def anyio_backend():
            return "asyncio"

        @pytest.mark.anyio
        async def test_unclosed_task_group():
            tg = anyio.create_task_group()
            await tg.__aenter__()
            # Forgot await tg.__aexit__(None, None, None)
        """
    )
    result = pytester.runpytest()
    result.assert_outcomes(failed=1)
    result.stdout.fnmatch_lines(["*Unclosed Structured-Concurrency Scopes: 1*", "*TaskGroup*"])
