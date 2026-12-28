"""The HTTP client of the language models, safe across event loops.

A connection belongs to the event loop that opened it.  The supervisor drives
several loops, one after the other and in different threads, and pydantic-ai
keeps one client for the whole process.  That client hands a connection of a loop
that has closed to the next call, which fails with ``Event loop is closed``.
"""

from __future__ import annotations

import asyncio
import threading
from functools import cache
from typing import Any

import httpx
from pydantic_ai.models import DEFAULT_HTTP_TIMEOUT, get_user_agent

__all__ = ["LoopBoundClient", "model_http_client"]


class LoopBoundClient(httpx.AsyncClient):
    """Sends each request with a client of the running event loop.

    *options* are those of ``httpx.AsyncClient``; every inner client gets them.
    """

    def __init__(self, **options: Any) -> None:
        super().__init__(**options)
        self._options = options
        self._clients: dict[asyncio.AbstractEventLoop, httpx.AsyncClient] = {}
        self._lock = threading.Lock()  # loops run in several threads

    def _of_this_loop(self) -> httpx.AsyncClient:
        loop = asyncio.get_running_loop()
        with self._lock:
            # A closed loop can no longer close its connections: they are dropped.
            for old in [k for k in self._clients if k.is_closed()]:
                del self._clients[old]
            if loop not in self._clients:
                self._clients[loop] = httpx.AsyncClient(**self._options)
            return self._clients[loop]

    async def send(self, request: httpx.Request, **how: Any) -> httpx.Response:
        return await self._of_this_loop().send(request, **how)


@cache
def model_http_client() -> httpx.AsyncClient:
    """The client that all models share, with the timeouts of pydantic-ai."""
    return LoopBoundClient(
        timeout=httpx.Timeout(DEFAULT_HTTP_TIMEOUT, connect=5),
        headers={"User-Agent": get_user_agent()},
    )
