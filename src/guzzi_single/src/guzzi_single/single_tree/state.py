
from abc import ABC, abstractmethod
from logging import Logger
from typing import Self

from guzzi_scheduler.typing import LoopLikeScheduler, Scheduler


class State(ABC):
    @property
    @abstractmethod
    def p_item_scheduler(self) -> LoopLikeScheduler:
        """
        schedule emition of items on dedicated trampoline
        to ensure that no items are emitted before subscription terminated
        """

    @abstractmethod
    def update_item_scheduler(self, scheduler: LoopLikeScheduler) -> Self: ...

    @property
    @abstractmethod
    def p_default_scheduler(self) -> Scheduler: ...

    @property
    @abstractmethod
    def p_lambda_trace_logger(self) -> Logger:
        """
        logs lambda trace in case an error occurs
        only used if raise_immediately is False
        """

