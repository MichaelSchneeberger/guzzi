from abc import ABC, abstractmethod
from dataclasses import dataclass, replace
from logging import Logger
from typing import Self, override

from guzzi_contcert.typing import ContCertLogger
from guzzi_scheduler.typing import LoopLikeScheduler, Scheduler


class BaseState(ABC):
    @property
    @abstractmethod
    def p_item_scheduler(self) -> LoopLikeScheduler:
        """
        Sources must schedule items on this scheduler
        to ensure that no items are emitted before subscription or requesting new items terminated
        """

    @property
    @abstractmethod
    def p_default_scheduler(self) -> Scheduler: ...

    @property
    @abstractmethod
    def p_error_logger(self) -> ContCertLogger: ...

    @abstractmethod
    def derive_flat_map_state(self, scheduler: LoopLikeScheduler) -> Self: ...


@dataclass
class BaseStateImpl(BaseState):
    item_scheduler: LoopLikeScheduler
    default_scheduler: Scheduler
    error_logger: Logger

    @property
    @override
    def p_item_scheduler(self) -> LoopLikeScheduler:
        return self.item_scheduler

    @property
    @override
    def p_default_scheduler(self) -> Scheduler:
        return self.default_scheduler

    @property
    @override
    def p_error_logger(self) -> Logger:
        return self.error_logger

    @override
    def derive_flat_map_state(self, scheduler: LoopLikeScheduler) -> Self:
        return replace(self, item_scheduler=scheduler)

