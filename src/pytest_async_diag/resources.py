"""Detection of unclosed aiohttp/httpx sessions, transports, asyncio servers, and sockets."""

from __future__ import annotations

import asyncio
import socket
import sys
import weakref
from collections import defaultdict
from dataclasses import dataclass
from typing import Any

from pytest_async_diag.tracker import (
    AsyncLifecycleTracker,
    ScopeFrame,
    UnclosedResourceEvent,
    capture_user_stack,
)

_RESOURCE_INTERNAL_MODULES = (
    "aiohttp/",
    "aiohttp\\",
    "httpx/",
    "httpx\\",
    "httpcore/",
    "httpcore\\",
    "socket.py",
)

_INTERNAL_SOCKET_CALLERS = (
    "asyncio/",
    "asyncio\\",
    "trio/",
    "trio\\",
    "anyio/",
    "anyio\\",
    "aiohttp/",
    "aiohttp\\",
    "httpx/",
    "httpx\\",
    "httpcore/",
    "httpcore\\",
    "selectors.py",
    "multiprocessing/",
    "multiprocessing\\",
    "concurrent/",
    "concurrent\\",
    "execnet/",
    "execnet\\",
    "xdist/",
    "xdist\\",
    "_pytest/",
    "_pytest\\",
    "urllib3/",
    "urllib3\\",
    "ssl.py",
)


@dataclass
class _TrackedResource:
    obj_id: int
    ref: weakref.ref[Any] | None
    kind: str
    name: str
    detail: str
    frame: ScopeFrame
    stack: tuple[str, ...]
    is_closed_fn: Any = None


class _ResourceState:
    """Per-tracker map of open tracked resources."""

    def __init__(self) -> None:
        self.open_resources: dict[str, dict[int, _TrackedResource]] = defaultdict(dict)
        self.resource_owner: dict[int, str] = {}
        self.reported_warnings: dict[str, set[str]] = defaultdict(set)


def _is_user_socket_allocation() -> bool:
    """Fast O(depth) check that a socket was allocated by user code rather than loop internals."""
    frame: Any
    try:
        frame = sys._getframe(2)
    except ValueError:
        return False

    checked = 0
    while frame is not None and checked < 8:
        filename = frame.f_code.co_filename.replace("\\", "/")
        frame = frame.f_back
        if (
            "pytest_async_diag" in filename
            or filename.endswith("/socket.py")
            or filename == "socket.py"
        ):
            continue
        checked += 1
        return not any(mod in filename for mod in _INTERNAL_SOCKET_CALLERS)
    return False


def _safe_weakref(obj: Any) -> weakref.ref[Any] | None:
    try:
        return weakref.ref(obj)
    except TypeError:
        return None


class _ResourceHookDispatcher:
    """Lazily hooks aiohttp, httpx, asyncio servers/transports, and sockets for leak detection."""

    def __init__(self) -> None:
        self._stack: list[tuple[AsyncLifecycleTracker, _ResourceState]] = []

        self._socket_hooked = False
        self._asyncio_server_hooked = False
        # Track hooked module objects (resilient to reloads / pytester sys.modules resets)
        self._hooked_aiohttp_mod: Any = None
        self._hooked_httpx_mod: Any = None

        # Saved originals
        self._orig_socket_init: Any = None
        self._orig_socket_close: Any = None
        self._orig_socket_detach: Any = None
        self._orig_create_server: Any = None

        self._orig_aiohttp_session_init: Any = None
        self._orig_aiohttp_session_close: Any = None
        self._orig_aiohttp_session_aexit: Any = None
        self._orig_aiohttp_conn_init: Any = None
        self._orig_aiohttp_conn_close: Any = None
        self._orig_aiohttp_conn_aexit: Any = None

        self._orig_httpx_client_init: Any = None
        self._orig_httpx_client_aclose: Any = None
        self._orig_httpx_client_aexit: Any = None
        self._orig_httpx_transport_init: Any = None
        self._orig_httpx_transport_aclose: Any = None
        self._orig_httpx_transport_aexit: Any = None

    def active(self) -> tuple[AsyncLifecycleTracker, _ResourceState] | None:
        return self._stack[-1] if self._stack else None

    def state_for(self, tracker: AsyncLifecycleTracker) -> _ResourceState | None:
        for trk, st in reversed(self._stack):
            if trk is tracker:
                return st
        return None

    def push(self, tracker: AsyncLifecycleTracker) -> None:
        self._stack.append((tracker, _ResourceState()))
        self.ensure_hooks_installed()

    def remove(self, tracker: AsyncLifecycleTracker) -> None:
        for idx in range(len(self._stack) - 1, -1, -1):
            if self._stack[idx][0] is tracker:
                self._stack.pop(idx)
                break
        if not self._stack:
            self._uninstall_all()

    def ensure_hooks_installed(self) -> None:
        if not self._stack:
            return
        self._install_socket_hooks()
        self._install_asyncio_server_hooks()
        if "aiohttp" in sys.modules:
            self._install_aiohttp_hooks()
        if "httpx" in sys.modules:
            self._install_httpx_hooks()

    def _track(
        self,
        obj: Any,
        *,
        kind: str,
        name: str,
        detail: str,
        is_closed_fn: Any = None,
    ) -> None:
        pair = self.active()
        if pair is None:
            return
        tracker, state = pair
        frame = tracker.active_thread_frame()
        if frame is None or frame.kind != "test":
            return
        cfg = tracker.get_item_config(frame.nodeid)
        if (
            cfg.mode == "off"
            or not cfg.detect_unclosed_resources
            or tracker.is_unclosed_resources_allowed(frame.nodeid)
        ):
            return

        obj_id = id(obj)
        stack = capture_user_stack(extra_internal=_RESOURCE_INTERNAL_MODULES)
        state.open_resources[frame.nodeid][obj_id] = _TrackedResource(
            obj_id=obj_id,
            ref=_safe_weakref(obj),
            kind=kind,
            name=name,
            detail=detail,
            frame=frame,
            stack=stack,
            is_closed_fn=is_closed_fn,
        )
        state.resource_owner[obj_id] = frame.nodeid

    def _mark_closed(self, obj: Any) -> None:
        pair = self.active()
        if pair is None:
            return
        _, state = pair
        obj_id = id(obj)
        owner = state.resource_owner.pop(obj_id, None)
        if owner is not None:
            state.open_resources[owner].pop(obj_id, None)

    def _suppress_owned_child(self, child: Any) -> None:
        pair = self.active()
        if pair is None or child is None:
            return
        _, state = pair
        child_id = id(child)
        owner = state.resource_owner.pop(child_id, None)
        if owner is not None:
            state.open_resources[owner].pop(child_id, None)

    def _install_socket_hooks(self) -> None:
        if self._socket_hooked:
            return
        self._socket_hooked = True
        disp = self

        self._orig_socket_init = socket.socket.__init__
        self._orig_socket_close = socket.socket.close
        self._orig_socket_detach = socket.socket.detach

        def patched_socket_init(self_sock: socket.socket, *args: Any, **kwargs: Any) -> None:
            disp._orig_socket_init(self_sock, *args, **kwargs)
            if disp.active() is not None and _is_user_socket_allocation():
                try:
                    fd = self_sock.fileno()
                except Exception:
                    fd = -1
                if fd != -1:
                    disp._track(
                        self_sock,
                        kind="socket",
                        name="socket.socket",
                        detail=(
                            f"Unclosed socket (fd={fd}, family={self_sock.family.name}, "
                            f"type={self_sock.type.name})"
                        ),
                        is_closed_fn=lambda s: getattr(s, "_closed", False) or s.fileno() == -1,
                    )

        def patched_socket_close(self_sock: socket.socket) -> None:
            disp._mark_closed(self_sock)
            disp._orig_socket_close(self_sock)

        def patched_socket_detach(self_sock: socket.socket) -> int:
            disp._mark_closed(self_sock)
            return int(disp._orig_socket_detach(self_sock))

        socket.socket.__init__ = patched_socket_init  # type: ignore[assignment,method-assign]
        socket.socket.close = patched_socket_close  # type: ignore[assignment,method-assign]
        socket.socket.detach = patched_socket_detach  # type: ignore[assignment,method-assign]

    def _install_asyncio_server_hooks(self) -> None:
        if self._asyncio_server_hooked:
            return
        self._asyncio_server_hooked = True
        disp = self

        self._orig_create_server = asyncio.BaseEventLoop.create_server

        async def patched_create_server(
            self_loop: asyncio.BaseEventLoop, *args: Any, **kwargs: Any
        ) -> Any:
            server = await disp._orig_create_server(self_loop, *args, **kwargs)
            if disp.active() is not None:
                orig_close = server.close

                def _tracked_close() -> None:
                    disp._mark_closed(server)
                    orig_close()

                server.close = _tracked_close
                disp._track(
                    server,
                    kind="asyncio-server",
                    name=type(server).__name__,
                    detail=(
                        "Unclosed asyncio server "
                        "(call 'server.close(); await server.wait_closed()')"
                    ),
                    is_closed_fn=lambda srv: not srv.is_serving(),
                )
            return server

        asyncio.BaseEventLoop.create_server = patched_create_server  # type: ignore[assignment,method-assign]

    def _install_aiohttp_hooks(self) -> None:
        aiohttp = sys.modules.get("aiohttp")
        if aiohttp is None or aiohttp is self._hooked_aiohttp_mod:
            return
        self._hooked_aiohttp_mod = aiohttp
        disp = self

        if hasattr(aiohttp, "BaseConnector"):
            conn_cls = aiohttp.BaseConnector
            orig_conn_init = conn_cls.__init__
            orig_conn_close = conn_cls.close
            orig_conn_aexit = getattr(conn_cls, "__aexit__", None)
            self._orig_aiohttp_conn_init = orig_conn_init
            self._orig_aiohttp_conn_close = orig_conn_close
            self._orig_aiohttp_conn_aexit = orig_conn_aexit

            def patched_conn_init(self_conn: Any, *args: Any, **kwargs: Any) -> None:
                orig_conn_init(self_conn, *args, **kwargs)
                disp._track(
                    self_conn,
                    kind="aiohttp",
                    name=type(self_conn).__name__,
                    detail=(
                        "Unclosed aiohttp connector "
                        "(call 'await connector.close()' or use 'async with')"
                    ),
                    is_closed_fn=lambda c: bool(getattr(c, "closed", False)),
                )

            async def patched_conn_close(self_conn: Any, *args: Any, **kwargs: Any) -> Any:
                disp._mark_closed(self_conn)
                return await orig_conn_close(self_conn, *args, **kwargs)

            conn_cls.__init__ = patched_conn_init
            conn_cls.close = patched_conn_close
            if orig_conn_aexit is not None:

                async def patched_conn_aexit(self_conn: Any, *args: Any, **kwargs: Any) -> Any:
                    disp._mark_closed(self_conn)
                    return await orig_conn_aexit(self_conn, *args, **kwargs)

                conn_cls.__aexit__ = patched_conn_aexit

        if hasattr(aiohttp, "ClientSession"):
            sess_cls = aiohttp.ClientSession
            orig_sess_init = sess_cls.__init__
            orig_sess_close = sess_cls.close
            orig_sess_aexit = getattr(sess_cls, "__aexit__", None)
            self._orig_aiohttp_session_init = orig_sess_init
            self._orig_aiohttp_session_close = orig_sess_close
            self._orig_aiohttp_session_aexit = orig_sess_aexit

            def patched_session_init(self_sess: Any, *args: Any, **kwargs: Any) -> None:
                orig_sess_init(self_sess, *args, **kwargs)
                if getattr(self_sess, "_connector_owner", False):
                    disp._suppress_owned_child(getattr(self_sess, "_connector", None))
                disp._track(
                    self_sess,
                    kind="aiohttp",
                    name=type(self_sess).__name__,
                    detail=(
                        "Unclosed aiohttp.ClientSession "
                        "(call 'await session.close()' or use 'async with')"
                    ),
                    is_closed_fn=lambda s: bool(getattr(s, "closed", False)),
                )

            async def patched_session_close(self_sess: Any, *args: Any, **kwargs: Any) -> Any:
                disp._mark_closed(self_sess)
                return await orig_sess_close(self_sess, *args, **kwargs)

            sess_cls.__init__ = patched_session_init
            sess_cls.close = patched_session_close
            if orig_sess_aexit is not None:

                async def patched_session_aexit(self_sess: Any, *args: Any, **kwargs: Any) -> Any:
                    disp._mark_closed(self_sess)
                    return await orig_sess_aexit(self_sess, *args, **kwargs)

                sess_cls.__aexit__ = patched_session_aexit

    def _install_httpx_hooks(self) -> None:
        httpx = sys.modules.get("httpx")
        if httpx is None or httpx is self._hooked_httpx_mod:
            return
        self._hooked_httpx_mod = httpx
        disp = self

        if hasattr(httpx, "AsyncHTTPTransport"):
            tr_cls = httpx.AsyncHTTPTransport
            orig_tr_init = tr_cls.__init__
            orig_tr_aclose = tr_cls.aclose
            orig_tr_aexit = getattr(tr_cls, "__aexit__", None)
            self._orig_httpx_transport_init = orig_tr_init
            self._orig_httpx_transport_aclose = orig_tr_aclose
            self._orig_httpx_transport_aexit = orig_tr_aexit

            def patched_tr_init(self_tr: Any, *args: Any, **kwargs: Any) -> None:
                orig_tr_init(self_tr, *args, **kwargs)
                disp._track(
                    self_tr,
                    kind="httpx",
                    name=type(self_tr).__name__,
                    detail=(
                        "Unclosed httpx.AsyncHTTPTransport "
                        "(call 'await transport.aclose()' or use 'async with')"
                    ),
                )

            async def patched_tr_aclose(self_tr: Any, *args: Any, **kwargs: Any) -> Any:
                disp._mark_closed(self_tr)
                return await orig_tr_aclose(self_tr, *args, **kwargs)

            tr_cls.__init__ = patched_tr_init
            tr_cls.aclose = patched_tr_aclose
            if orig_tr_aexit is not None:

                async def patched_tr_aexit(self_tr: Any, *args: Any, **kwargs: Any) -> Any:
                    disp._mark_closed(self_tr)
                    return await orig_tr_aexit(self_tr, *args, **kwargs)

                tr_cls.__aexit__ = patched_tr_aexit

        if hasattr(httpx, "AsyncClient"):
            client_cls = httpx.AsyncClient
            orig_cl_init = client_cls.__init__
            orig_cl_aclose = client_cls.aclose
            orig_cl_aexit = getattr(client_cls, "__aexit__", None)
            self._orig_httpx_client_init = orig_cl_init
            self._orig_httpx_client_aclose = orig_cl_aclose
            self._orig_httpx_client_aexit = orig_cl_aexit

            def patched_client_init(self_cl: Any, *args: Any, **kwargs: Any) -> None:
                orig_cl_init(self_cl, *args, **kwargs)
                if kwargs.get("transport") is None:
                    disp._suppress_owned_child(getattr(self_cl, "_transport", None))
                disp._track(
                    self_cl,
                    kind="httpx",
                    name=type(self_cl).__name__,
                    detail=(
                        "Unclosed httpx.AsyncClient "
                        "(call 'await client.aclose()' or use 'async with')"
                    ),
                    is_closed_fn=lambda c: bool(getattr(c, "is_closed", False)),
                )

            async def patched_client_aclose(self_cl: Any, *args: Any, **kwargs: Any) -> Any:
                disp._mark_closed(self_cl)
                return await orig_cl_aclose(self_cl, *args, **kwargs)

            client_cls.__init__ = patched_client_init
            client_cls.aclose = patched_client_aclose
            if orig_cl_aexit is not None:

                async def patched_client_aexit(self_cl: Any, *args: Any, **kwargs: Any) -> Any:
                    disp._mark_closed(self_cl)
                    return await orig_cl_aexit(self_cl, *args, **kwargs)

                client_cls.__aexit__ = patched_client_aexit

    def record_resource_warning(
        self,
        tracker: AsyncLifecycleTracker,
        nodeid: str,
        message: str,
        filename: str,
        lineno: int,
    ) -> None:
        """Fallback capture for ResourceWarning on sockets or transports not directly hooked."""
        state = self.state_for(tracker)
        if state is None:
            return
        low = message.lower()
        if "unclosed <socket.socket" in low:
            kind, name = "socket", "socket.socket"
        elif "unclosed transport" in low:
            kind, name = "asyncio-transport", "BaseTransport"
        else:
            return

        if any(r.kind == kind for r in state.open_resources.get(nodeid, {}).values()):
            return
        if message in state.reported_warnings[nodeid]:
            return
        state.reported_warnings[nodeid].add(message)
        tracker.record_unclosed_resource(
            nodeid,
            UnclosedResourceEvent(
                kind=kind,
                name=name,
                detail=f"{message} ({filename}:{lineno})",
                created_by=tracker.active_thread_frame(),
                stack=(),
            ),
        )

    def check_test_resources(self, tracker: AsyncLifecycleTracker, nodeid: str) -> None:
        """Report any tracked aiohttp/httpx clients, transports, servers, or sockets left open."""
        state = self.state_for(tracker)
        if state is None:
            return
        cfg = tracker.get_item_config(nodeid)

        entries = state.open_resources.pop(nodeid, {})
        for obj_id, res in entries.items():
            state.resource_owner.pop(obj_id, None)
            if (
                cfg.mode == "off"
                or not cfg.detect_unclosed_resources
                or tracker.is_unclosed_resources_allowed(nodeid)
            ):
                continue

            if res.ref is not None and res.is_closed_fn is not None:
                obj = res.ref()
                if obj is not None:
                    try:
                        if res.is_closed_fn(obj):
                            continue
                    except Exception:
                        pass

            tracker.record_unclosed_resource(
                nodeid,
                UnclosedResourceEvent(
                    kind=res.kind,
                    name=res.name,
                    detail=res.detail,
                    created_by=res.frame,
                    stack=res.stack,
                ),
            )

    def _uninstall_all(self) -> None:
        if self._socket_hooked:
            if self._orig_socket_init is not None:
                socket.socket.__init__ = self._orig_socket_init  # type: ignore[method-assign]
            if self._orig_socket_close is not None:
                socket.socket.close = self._orig_socket_close  # type: ignore[method-assign]
            if self._orig_socket_detach is not None:
                socket.socket.detach = self._orig_socket_detach  # type: ignore[method-assign]
        self._socket_hooked = False

        if self._asyncio_server_hooked and self._orig_create_server is not None:
            asyncio.BaseEventLoop.create_server = self._orig_create_server  # type: ignore[method-assign]
        self._asyncio_server_hooked = False

        if self._hooked_aiohttp_mod is not None:
            aiohttp = self._hooked_aiohttp_mod
            if self._orig_aiohttp_conn_init is not None and hasattr(aiohttp, "BaseConnector"):
                aiohttp.BaseConnector.__init__ = self._orig_aiohttp_conn_init
                aiohttp.BaseConnector.close = self._orig_aiohttp_conn_close
                if self._orig_aiohttp_conn_aexit is not None:
                    aiohttp.BaseConnector.__aexit__ = self._orig_aiohttp_conn_aexit
            if self._orig_aiohttp_session_init is not None and hasattr(aiohttp, "ClientSession"):
                aiohttp.ClientSession.__init__ = self._orig_aiohttp_session_init
                aiohttp.ClientSession.close = self._orig_aiohttp_session_close
                if self._orig_aiohttp_session_aexit is not None:
                    aiohttp.ClientSession.__aexit__ = self._orig_aiohttp_session_aexit
        self._hooked_aiohttp_mod = None

        if self._hooked_httpx_mod is not None:
            httpx = self._hooked_httpx_mod
            if self._orig_httpx_transport_init is not None and hasattr(
                httpx, "AsyncHTTPTransport"
            ):
                httpx.AsyncHTTPTransport.__init__ = self._orig_httpx_transport_init
                httpx.AsyncHTTPTransport.aclose = self._orig_httpx_transport_aclose
                if self._orig_httpx_transport_aexit is not None:
                    httpx.AsyncHTTPTransport.__aexit__ = self._orig_httpx_transport_aexit
            if self._orig_httpx_client_init is not None and hasattr(httpx, "AsyncClient"):
                httpx.AsyncClient.__init__ = self._orig_httpx_client_init
                httpx.AsyncClient.aclose = self._orig_httpx_client_aclose
                if self._orig_httpx_client_aexit is not None:
                    httpx.AsyncClient.__aexit__ = self._orig_httpx_client_aexit
        self._hooked_httpx_mod = None


RESOURCE_DISPATCHER = _ResourceHookDispatcher()
