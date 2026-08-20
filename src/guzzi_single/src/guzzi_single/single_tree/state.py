
from abc import ABC, abstractmethod
from logging import Logger
from typing import Self

from guzzi_scheduler.typing import LoopLikeScheduler, Scheduler


class BaseState(ABC):
    @property
    @abstractmethod
    def p_item_scheduler(self) -> LoopLikeScheduler:
        """
        schedule emition of items on dedicated trampoline
        to ensure that no items are emitted before subscription terminated
        """

    # @abstractmethod
    # def update_item_scheduler(self, scheduler: LoopLikeScheduler) -> Self: ...

    @abstractmethod
    def derive_flat_map_state(self, scheduler: LoopLikeScheduler) -> Self: ...

    @property
    @abstractmethod
    def p_default_scheduler(self) -> Scheduler: ...

    @property
    @abstractmethod
    def p_error_logger(self) -> Logger: ...

