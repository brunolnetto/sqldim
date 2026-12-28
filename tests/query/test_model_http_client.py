"""A model call works whatever event loops earlier calls ran in (#367)."""

from __future__ import annotations

import asyncio
import json
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import httpx
import pytest

from sqldim.core.query.dgm.nl._http import LoopBoundClient

pytest.importorskip("openai")

ANSWER = json.dumps(
    {
        "id": "x",
        "object": "chat.completion",
        "created": 1,
        "model": "m",
        "choices": [
            {
                "index": 0,
                "finish_reason": "stop",
                "message": {"role": "assistant", "content": "ok"},
            }
        ],
    }
).encode()


class _Service(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self) -> None:
        super().__init__(("127.0.0.1", 0), _Handler)
        self.callers: list[Any] = []
        self.together = threading.Barrier(1)


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"  # connections stay open
    server: _Service

    def log_message(self, *args: Any) -> None: ...

    def do_POST(self) -> None:
        self.rfile.read(int(self.headers["Content-Length"]))
        self.server.callers.append(self.client_address)
        self.server.together.wait(timeout=10)
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(ANSWER)))
        self.end_headers()
        self.wfile.write(ANSWER)


@pytest.fixture
def service() -> Iterator[_Service]:
    server = _Service()
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield server
    server.shutdown()
    server.server_close()


def _url(service: _Service) -> str:
    return f"http://127.0.0.1:{service.server_port}/v1"


def test_a_call_after_a_loop_that_closed(service: _Service) -> None:
    """The planner plans again after a round of steps that ran in their own loop."""
    from pydantic_ai import Agent

    from sqldim.core.query.dgm.nl._agents import make_model
    from sqldim.core.query.dgm.nl.supervisor._graph import _run_sync

    agent: Any = Agent(make_model("openai", "m", base_url=_url(service), api_key="k"))
    parallel = 5  # more than the client's three attempts

    async def steps() -> None:
        await asyncio.gather(*(agent.run("a step") for _ in range(parallel)))

    agent.run_sync("plan")
    service.together = threading.Barrier(parallel)  # each on its own connection
    _run_sync(steps())
    service.together = threading.Barrier(1)
    assert agent.run_sync("plan again").output == "ok"
    assert len(service.callers) == parallel + 2, "no call was sent twice"


def test_connections_are_kept_within_a_loop(service: _Service) -> None:
    client = LoopBoundClient()

    async def calls(n: int) -> None:
        for _ in range(n):
            await client.post(_url(service), content=b"{}")

    asyncio.run(calls(3))
    assert len(set(service.callers)) == 1
    asyncio.run(calls(2))
    assert len(set(service.callers)) == 2
    assert len(client._clients) == 1, "the client of the closed loop is dropped"


def test_the_options_reach_every_loop() -> None:
    def answer(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text=request.headers["x-of"])

    client = LoopBoundClient(
        transport=httpx.MockTransport(answer), headers={"x-of": "all"}
    )

    async def call() -> str:
        return (await client.get("http://service")).text

    assert [asyncio.run(call()) for _ in range(2)] == ["all", "all"]
