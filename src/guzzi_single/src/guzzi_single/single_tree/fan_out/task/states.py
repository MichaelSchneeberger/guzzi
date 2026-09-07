from __future__ import annotations

from abc import ABC
from dataclasses import dataclass, replace


class TaskState(ABC):
    pass


@dataclass(frozen=True)
class UnexpectedState(TaskState):
    msg: str


@dataclass(frozen=True)
class InitialState(TaskState):
    pass


@dataclass(frozen=True)
class NonCancelled(TaskState):
    subscribed: set[int]
    cancelled: set[int]


@dataclass(frozen=True)
class ActiveState(NonCancelled):
    counter: int
    is_outer_cancelled: bool

    def copy(
        self, 
        counter: int | None = None,
        subscribed: set[int] | None = None,
        cancelled: set[int] | None = None,
        is_outer_cancelled: bool | None = None,
    ):
        return replace(
            self,
            counter=counter if counter is not None else self.counter,
            subscribed=subscribed if subscribed is not None else self.subscribed,
            cancelled=cancelled if cancelled is not None else self.cancelled,
            is_outer_cancelled=is_outer_cancelled if is_outer_cancelled is not None else self.is_outer_cancelled,
        )


@dataclass(frozen=True)
class OnSuccessState(NonCancelled):
    pass


@dataclass(frozen=True)
class OnErrorState(NonCancelled):
    pass


@dataclass(frozen=True)
class CancelledState(TaskState): ...

