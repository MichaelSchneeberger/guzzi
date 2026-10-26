from abc import ABC, abstractmethod
from dataclasses import dataclass, replace
from logging import Logger
from typing import Self, override

from guzzi_reactive_primitives.typing import ItemScheduler

from guzzi_contcert.typing import ContCertLogger
from guzzi_scheduler.typing import Scheduler

# Todo: Delete me
class BaseState(ABC):
    @property
    @abstractmethod
    def p_item_scheduler(self) -> ItemScheduler: ...

    @property
    @abstractmethod
    def p_default_scheduler(self) -> Scheduler: ...

    @property
    @abstractmethod
    def p_error_logger(self) -> Logger: ...

    @property
    @abstractmethod
    def p_contcert_logger(self) -> ContCertLogger: ...

    @abstractmethod
    def derive_state(
        self,
        item_scheduler: ItemScheduler,
    ) -> Self: ...


@dataclass(frozen=True)
class BaseStateImpl(BaseState):
    item_scheduler: ItemScheduler
    default_scheduler: Scheduler
    error_logger: Logger
    contcert_logger: ContCertLogger

    @property
    @override
    def p_item_scheduler(self) -> ItemScheduler:
        return self.item_scheduler

    @property
    @override
    def p_default_scheduler(self) -> Scheduler:
        return self.default_scheduler

    @property
    @override
    def p_error_logger(self) -> Logger:
        return self.error_logger

    @property
    @override
    def p_contcert_logger(self) -> ContCertLogger:
        return self.contcert_logger

    @override
    def derive_state(
        self,
        item_scheduler: ItemScheduler,
    ) -> Self:
        return replace(self, item_scheduler=item_scheduler)
