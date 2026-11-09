from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import override

from guzzi_reactive_primitives.typing import ItemScheduler


@dataclass
class RequestNext(ABC):
    @property
    @abstractmethod
    def p_item_scheduler(self) -> ItemScheduler: ...


type RequestNotification = RequestNext


@dataclass
class RequestNextImpl(RequestNext):
    item_scheduler: ItemScheduler

    @property
    @override
    def p_item_scheduler(self) -> ItemScheduler:
        return self.item_scheduler


def init_request_next(
    item_scheduler: ItemScheduler,
) -> RequestNext:
    return RequestNextImpl(
        item_scheduler=item_scheduler,
    )
