import asyncio
import json
import socket
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx
import uvicorn
from dishka import Provider, Scope, provide
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from job_ingestor.infrastructure.http import UrlGuard
from tests.unit.fakes import PublicResolver, mock_transport

FIXTURES = Path(__file__).parent / "fixtures"
RECORDED = {
    "boards-api.greenhouse.io/v1/boards/acme/jobs": "greenhouse_acme.json",
    "api.lever.co/v0/postings/beta": "lever_beta.json",
}


@dataclass(frozen=True, slots=True)
class Received:
    path: str
    headers: dict[str, str]
    body: dict[str, Any]


@dataclass
class FakeJobMatcher:
    url: str = ""
    # When set, /ingest/* answers 401 to any other X-Ingest-Token, as JobMatcher does.
    token: str | None = None
    # External ids answered with 422 the first time they arrive
    reject_once: set[str] = field(default_factory=set)
    received: list[Received] = field(default_factory=list)
    refused: int = 0
    rejected: int = 0
    probes: int = 0
    arrived: asyncio.Condition = field(default_factory=asyncio.Condition)

    def accepts(self, request: Request) -> bool:
        return self.token is None or request.headers.get("x-ingest-token") == self.token

    def bodies(self, path: str) -> list[dict[str, Any]]:
        return [r.body for r in self.received if r.path == path]

    async def record(self, received: Received) -> None:
        async with self.arrived:
            self.received.append(received)
            self.arrived.notify_all()

    async def wait_for(self, path: str, count: int, timeout_s: float = 30.0) -> None:
        await self.wait_until(lambda: len(self.bodies(path)) >= count, timeout_s)

    async def wait_until(self, predicate: Callable[[], bool], timeout_s: float = 30.0) -> None:
        async with asyncio.timeout(timeout_s), self.arrived:
            await self.arrived.wait_for(predicate)

    async def probed(self) -> None:
        async with self.arrived:
            self.probes += 1
            self.arrived.notify_all()


def jobmatcher_app(matcher: FakeJobMatcher) -> FastAPI:
    app = FastAPI()

    @app.get("/ingest/ready", response_model=None)
    async def ready(request: Request) -> dict[str, str] | JSONResponse:
        await matcher.probed()
        if not matcher.accepts(request):
            return JSONResponse({"detail": "invalid ingest token"}, status_code=401)
        return {"status": "ready"}

    @app.post("/ingest/{kind}", status_code=202, response_model=None)
    async def ingest(kind: str, request: Request) -> dict[str, str] | JSONResponse:
        if not matcher.accepts(request):
            matcher.refused += 1
            return JSONResponse({"detail": "invalid ingest token"}, status_code=401)
        body = json.loads(await request.body())
        if body.get("external_id") in matcher.reject_once:
            matcher.reject_once.discard(body["external_id"])
            matcher.rejected += 1
            return JSONResponse({"detail": "title missing"}, status_code=422)
        await matcher.record(Received(request.url.path, dict(request.headers), body))
        return {"status": "accepted"}

    return app


@asynccontextmanager
async def running_jobmatcher() -> AsyncIterator[FakeJobMatcher]:
    matcher = FakeJobMatcher()
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    matcher.url = f"http://127.0.0.1:{listener.getsockname()[1]}"
    config = uvicorn.Config(jobmatcher_app(matcher), log_level="warning", lifespan="off")
    server = uvicorn.Server(config)
    serving = asyncio.create_task(server.serve(sockets=[listener]))
    try:
        yield matcher
    finally:
        server.should_exit = True
        await serving


def recorded_source(request: httpx.Request) -> httpx.Response:
    fixture = RECORDED.get(f"{request.url.host}{request.url.path}")
    if fixture is None:
        return httpx.Response(404, json={"error": "not recorded"})
    return httpx.Response(200, content=(FIXTURES / fixture).read_bytes())


class RecordedSourcesProvider(Provider):
    scope = Scope.APP

    @provide
    async def http_client(self) -> AsyncIterator[httpx.AsyncClient]:
        client = httpx.AsyncClient(transport=mock_transport(recorded_source))
        yield client
        await client.aclose()

    @provide
    def url_guard(self) -> UrlGuard:
        return UrlGuard(PublicResolver())
