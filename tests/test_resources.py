from __future__ import annotations

import pytest

pytest_plugins = ["pytester"]


def test_detects_unclosed_aiohttp_client_session(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(
        """
        import asyncio
        import aiohttp

        def test_leaks_aiohttp_session():
            async def main():
                session = aiohttp.ClientSession()
                assert not session.closed
                # Forgot await session.close()
            asyncio.run(main())
        """
    )
    result = pytester.runpytest()
    result.assert_outcomes(failed=1)
    result.stdout.fnmatch_lines(
        [
            "*Unclosed Transports & Sockets: 1*",
            "*[aiohttp]*ClientSession*",
        ]
    )


def test_closed_aiohttp_session_passes(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(
        """
        import asyncio
        import aiohttp

        def test_closes_aiohttp_session():
            async def main():
                async with aiohttp.ClientSession() as session:
                    assert not session.closed
            asyncio.run(main())
        """
    )
    result = pytester.runpytest()
    result.assert_outcomes(passed=1)


def test_detects_unclosed_aiohttp_connector(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(
        """
        import asyncio
        import aiohttp

        def test_leaks_connector():
            async def main():
                conn = aiohttp.TCPConnector()
                assert not conn.closed
            asyncio.run(main())
        """
    )
    result = pytester.runpytest()
    result.assert_outcomes(failed=1)
    result.stdout.fnmatch_lines(
        [
            "*Unclosed Transports & Sockets: 1*",
            "*[aiohttp]*TCPConnector*",
        ]
    )


def test_detects_unclosed_httpx_async_client_and_transport(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(
        """
        import asyncio
        import httpx

        def test_leaks_httpx_client():
            async def main():
                client = httpx.AsyncClient(verify=False)
                assert not client.is_closed
            asyncio.run(main())

        def test_leaks_httpx_transport():
            async def main():
                transport = httpx.AsyncHTTPTransport(verify=False)
                assert transport is not None
            asyncio.run(main())

        def test_closes_httpx_client_cleanly():
            async def main():
                async with httpx.AsyncClient(verify=False) as client:
                    assert not client.is_closed
            asyncio.run(main())
        """
    )
    result = pytester.runpytest("--async-diag-slow-ms=0")
    result.assert_outcomes(passed=1, failed=2)
    out = result.stdout.str()
    assert "[httpx] AsyncClient" in out
    assert "[httpx] AsyncHTTPTransport" in out


def test_detects_unclosed_socket_and_allows_closed_socket(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(
        """
        import socket

        def test_leaks_live_socket():
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            assert s.fileno() != -1
            # Keep alive in a list or drop without closing
            _LEAKED.append(s)

        _LEAKED = []

        def test_leaks_gc_socket():
            socket.socket(socket.AF_INET, socket.SOCK_STREAM)

        def test_closes_socket_cleanly():
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                assert s.fileno() != -1
        """
    )
    result = pytester.runpytest()
    result.assert_outcomes(passed=1, failed=2)
    result.stdout.fnmatch_lines(["*Unclosed Transports & Sockets: 1*", "*[socket]*"])


def test_detects_unclosed_asyncio_server_and_transport(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(
        """
        import asyncio

        def test_leaks_asyncio_server():
            async def handle(reader, writer):
                writer.close()

            async def main():
                server = await asyncio.start_server(handle, "127.0.0.1", 0)
                assert server.is_serving()
                # Forgot server.close() and await server.wait_closed()

            asyncio.run(main())

        def test_closes_asyncio_server_cleanly():
            async def handle(reader, writer):
                writer.close()

            async def main():
                server = await asyncio.start_server(handle, "127.0.0.1", 0)
                server.close()
                await server.wait_closed()

            asyncio.run(main())
        """
    )
    result = pytester.runpytest()
    result.assert_outcomes(passed=1, failed=1)
    result.stdout.fnmatch_lines(["*Unclosed Transports & Sockets: 1*", "*asyncio*"])


def test_allows_unclosed_resources_with_marker_and_fixture(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(
        """
        import asyncio
        import httpx
        import pytest

        @pytest.mark.async_diag(allow_unclosed_resources=True)
        def test_marker_allows_unclosed_httpx():
            async def main():
                _ = httpx.AsyncClient(verify=False)
            asyncio.run(main())

        def test_fixture_allows_unclosed_httpx(async_diag):
            async_diag.allow_unclosed_resources()
            async def main():
                _ = httpx.AsyncClient(verify=False)
            asyncio.run(main())
        """
    )
    result = pytester.runpytest("--async-diag-slow-ms=0")
    result.assert_outcomes(passed=2)
