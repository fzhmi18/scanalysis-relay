"""Keep unit tests offline, including module imports and background jobs."""
import socket

import httpx
import pytest


def pytest_sessionstart(session):
    patch = pytest.MonkeyPatch()

    def blocked_socket(*args, **kwargs):
        raise OSError("Unit tests require a mocked upstream transport")

    def blocked_http(self, request):
        raise httpx.ConnectError("Unit tests require MockTransport", request=request)

    async def blocked_async_http(self, request):
        raise httpx.ConnectError("Unit tests require MockTransport", request=request)

    # Leave MockTransport and Starlette's in-process transport operational.
    # Session scope also covers legacy module-level app construction and daemon
    # workers that outlive a single fixture's teardown timeout.
    patch.setattr(socket, "create_connection", blocked_socket)
    patch.setattr(httpx.HTTPTransport, "handle_request", blocked_http)
    patch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", blocked_async_http)
    session._offline_patch = patch


def pytest_sessionfinish(session, exitstatus):
    session._offline_patch.undo()
