from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from typing import Literal, Never, NoReturn


@dataclass(frozen=True, slots=True)
class Ok[T]:
    value: T

    def __bool__(self) -> Literal[True]:
        return True

    def map[U](self, fn: Callable[[T], U]) -> "Ok[U]":
        return Ok(fn(self.value))

    def map_err(self, fn: Callable[[Never], object]) -> "Ok[T]":
        return self

    def and_then[U, F](self, fn: "Callable[[T], Result[U, F]]") -> "Result[U, F]":
        return fn(self.value)

    def unwrap(self) -> T:
        return self.value

    def unwrap_or[U](self, default: U) -> T:
        return self.value


@dataclass(frozen=True, slots=True)
class Err[E]:
    error: E

    def __bool__(self) -> Literal[False]:
        return False

    def map(self, fn: Callable[[Never], object]) -> "Err[E]":
        return self

    def map_err[F](self, fn: Callable[[E], F]) -> "Err[F]":
        return Err(fn(self.error))

    def and_then(self, fn: Callable[[Never], object]) -> "Err[E]":
        return self

    def unwrap(self) -> NoReturn:
        raise UnwrapError(self.error)

    def unwrap_or[U](self, default: U) -> U:
        return default


type Result[T, E] = Ok[T] | Err[E]


class UnwrapError(Exception):
    def __init__(self, error: object) -> None:
        super().__init__(f"unwrap called on Err: {error!r}")
        self.error = error


def partition[T, E](results: Iterable[Result[T, E]]) -> tuple[tuple[T, ...], tuple[E, ...]]:
    materialized = tuple(results)
    oks = tuple(r.value for r in materialized if isinstance(r, Ok))
    errs = tuple(r.error for r in materialized if isinstance(r, Err))
    return oks, errs


async def attempt[T, E](
    action: Callable[[], Awaitable[T]],
    on_error: Callable[[Exception], E],
    errors: tuple[type[Exception], ...] = (Exception,),
) -> Result[T, E]:
    try:
        return Ok(await action())
    except errors as exc:
        return Err(on_error(exc))
