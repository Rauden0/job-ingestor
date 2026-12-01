import pytest

from job_ingestor.domain.result import Err, Ok, Result, UnwrapError, attempt, partition


def half(x: int) -> Result[int, str]:
    return Ok(x // 2) if x % 2 == 0 else Err(f"{x} is odd")


def test_ok_is_truthy_and_err_is_falsy() -> None:
    assert Ok(0)
    assert not Err("boom")


def test_map_applies_only_to_ok() -> None:
    assert Ok(2).map(lambda x: x + 1) == Ok(3)
    assert Err("e").map(lambda x: x) == Err("e")


def test_map_err_applies_only_to_err() -> None:
    assert Err("e").map_err(str.upper) == Err("E")
    assert Ok(1).map_err(str) == Ok(1)


def test_and_then_chains_until_first_error() -> None:
    assert Ok(8).and_then(half).and_then(half) == Ok(2)
    assert Ok(6).and_then(half).and_then(half) == Err("3 is odd")


def test_unwrap_on_err_raises() -> None:
    with pytest.raises(UnwrapError):
        Err("e").unwrap()


def test_unwrap_or_returns_default_on_err() -> None:
    assert Err("e").unwrap_or(5) == 5
    assert Ok(1).unwrap_or(5) == 1


def test_partition_splits_values_and_errors_from_generator() -> None:
    oks, errs = partition(half(x) for x in (2, 3, 4))
    assert oks == (1, 2)
    assert errs == ("3 is odd",)


async def test_attempt_converts_exception_to_err() -> None:
    async def boom() -> int:
        raise ValueError("bad")

    async def fine() -> int:
        return 1

    assert await attempt(fine, str) == Ok(1)
    assert await attempt(boom, lambda exc: type(exc).__name__) == Err("ValueError")


async def test_attempt_does_not_catch_unlisted_exceptions() -> None:
    async def boom() -> int:
        raise KeyError("x")

    with pytest.raises(KeyError):
        await attempt(boom, str, errors=(ValueError,))
