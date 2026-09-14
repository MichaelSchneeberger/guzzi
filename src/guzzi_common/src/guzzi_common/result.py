from dataclasses import dataclass


@dataclass(frozen=True)
class Ok[T]:
    value: T

def init_ok[T](value: T) -> Ok[T]:
    return Ok(value=value)


@dataclass(frozen=True)
class Err[E]:
    error: E


def init_err[E](error: E) -> Err[E]:
    return Err(error=error)


type Result[T, E] = Ok[T] | Err[E]

