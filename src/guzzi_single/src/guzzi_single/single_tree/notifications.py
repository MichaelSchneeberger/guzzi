from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import override

from guzzi_reactive_primitives.typing import ItemScheduler


@dataclass
class OnSuccess[U](ABC):
    @property
    @abstractmethod
    def p_item(self) -> U: ...

    @property
    @abstractmethod
    def p_item_scheduler(self) -> ItemScheduler: ...


@dataclass
class OnError[E](ABC):
    @property
    @abstractmethod
    def p_exception(self) -> E: ...

    @property
    @abstractmethod
    def p_item_scheduler(self) -> ItemScheduler: ...


type Notification[U, E] = OnSuccess[U] | OnError[E]


@dataclass
class OnSuccessImpl[U](OnSuccess[U]):
    item: U
    item_scheduler: ItemScheduler

    @property
    @override
    def p_item(self) -> U:
        return self.item

    @property
    @override
    def p_item_scheduler(self) -> ItemScheduler:
        return self.item_scheduler


def init_on_success[U](
    item: U,
    item_scheduler: ItemScheduler,
) -> OnSuccess[U]:
    return OnSuccessImpl(
        item=item,
        item_scheduler=item_scheduler,
    )


@dataclass
class OnErrorImpl[E](OnError[E]):
    exception: E
    item_scheduler: ItemScheduler

    @property
    @override
    def p_exception(self) -> E:
        return self.exception

    @property
    @override
    def p_item_scheduler(self) -> ItemScheduler:
        return self.item_scheduler


def init_on_error[E](
    exception: E,
    item_scheduler: ItemScheduler,
) -> OnError[E]:
    return OnErrorImpl(
        exception=exception,
        item_scheduler=item_scheduler,
    )
