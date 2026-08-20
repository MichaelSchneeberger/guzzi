from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import override

from guzzi_scheduler.typing import LoopLikeScheduler, Trampoline


@dataclass
class RequestNext(ABC):
    @property
    @abstractmethod
    def p_trampoline(self) -> Trampoline: ...

    @property
    @abstractmethod
    def p_item_scheduler(self) -> LoopLikeScheduler: ...


type RequestNotification = RequestNext


@dataclass
class RequestNextImpl(RequestNext):
    trampoline: Trampoline
    item_scheduler: LoopLikeScheduler

    @property
    @override
    def p_trampoline(self) -> Trampoline:
        return self.trampoline

    @property
    @override
    def p_item_scheduler(self) -> LoopLikeScheduler:
        return self.item_scheduler


def init_request_next(
    trampoline: Trampoline,
    item_scheduler: LoopLikeScheduler,
) -> RequestNext:
    return RequestNextImpl(
        trampoline=trampoline,
        item_scheduler=item_scheduler,
    )

