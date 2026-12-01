import asyncio
import tempfile
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager, suppress
from pathlib import Path

from job_ingestor.log import get_logger

HEARTBEAT_FILE = Path(tempfile.gettempdir()) / "job-ingestor.heartbeat"

log = get_logger(__name__)


async def beat(path: Path, alive: Callable[[], bool], interval_s: float) -> None:
    while True:
        if alive():
            try:
                path.touch()  # noqa: ASYNC240 - instant, on the local tmpfs
            except OSError:  # the health check reports it
                log.exception("cannot touch the heartbeat file %s", path)
        await asyncio.sleep(interval_s)


@asynccontextmanager
async def heartbeat(alive: Callable[[], bool], interval_s: float) -> AsyncIterator[None]:
    """A worker serves no HTTP: its health check reads how old a file is that it touches while
    it can reach the broker (deploy/docker-compose.yml)."""
    # one left by an earlier run of this container must not vouch for this one
    with suppress(OSError):
        HEARTBEAT_FILE.unlink()
    beating = asyncio.create_task(beat(HEARTBEAT_FILE, alive, interval_s))
    try:
        yield
    finally:
        beating.cancel()
