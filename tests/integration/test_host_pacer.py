import asyncio

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from job_ingestor.infrastructure.db.host_pacer import DatabaseHostPacer

HOUR = 3600.0
# far more than the statements take, far less than the interval
SLACK = 60.0


async def test_reservations_of_one_host_follow_one_another(engine: AsyncEngine) -> None:
    first, second = DatabaseHostPacer(engine), DatabaseHostPacer(engine)

    waits = [(await pacer.reserve("www.jobs.cz", HOUR)).unwrap() for pacer in (first, second)]

    assert waits[0] == 0
    assert waits[1] == pytest.approx(HOUR, abs=SLACK)


async def test_concurrent_reservations_get_slots_of_their_own(engine: AsyncEngine) -> None:
    pacer = DatabaseHostPacer(engine)

    results = await asyncio.gather(*(pacer.reserve("www.jobs.cz", HOUR) for _ in range(5)))

    waits = sorted(result.unwrap() for result in results)
    assert waits == pytest.approx([n * HOUR for n in range(5)], abs=SLACK)


async def test_hosts_do_not_wait_for_each_other(engine: AsyncEngine) -> None:
    pacer = DatabaseHostPacer(engine)
    assert await pacer.reserve("www.jobs.cz", HOUR)

    assert (await pacer.reserve("remoteok.com", HOUR)).unwrap() == 0


async def test_a_slot_long_past_does_not_delay_the_next(engine: AsyncEngine) -> None:
    async with engine.begin() as connection:
        await connection.execute(
            text("INSERT INTO host_slot VALUES ('www.jobs.cz', now() - interval '1 day')")
        )
    pacer = DatabaseHostPacer(engine)

    assert (await pacer.reserve("www.jobs.cz", HOUR)).unwrap() == 0
    assert (await pacer.reserve("www.jobs.cz", HOUR)).unwrap() == pytest.approx(HOUR, abs=SLACK)
