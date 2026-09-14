from __future__ import annotations

from abc import ABC
from dataclasses import dataclass, replace


class MutexState(ABC):
    pass


@dataclass(frozen=True)
class UnexpectedState(MutexState):
    msg: str


@dataclass(frozen=True)
class IdleState(MutexState):
    pass


@dataclass(frozen=True)
class ActiveState(MutexState):
    current: int
    aquired: list[int]
    cancelled: set[int]

    def copy(
        self, 
        current: int | None = None,
        aquired: list[int] | None = None,
        cancelled: set[int] | None = None,
    ):
        return replace(
            self,
            current=current if current is not None else self.current,
            aquired=aquired if aquired is not None else self.aquired,
            cancelled=cancelled if cancelled is not None else self.cancelled,
        )

