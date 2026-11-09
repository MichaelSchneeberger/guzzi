
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, replace
from typing import override

from guzzi_reactive_primitives.typing import ItemScheduler

from guzzi_flowable.flowable_tree.request_observer import RequestObserver


@dataclass
class OnNext[U](ABC):
    @property
    @abstractmethod
    def p_item(self) -> U: ...

    @property
    @abstractmethod
    def p_item_scheduler(self) -> ItemScheduler: ...

    @property
    @abstractmethod
    def p_observer(self) -> RequestObserver: ...

    @abstractmethod
    def update_item[V](self, item: V) -> OnNext[V]: ...


@dataclass
class OnNextAndComplete[U](ABC):
    @property
    @abstractmethod
    def p_item(self) -> U: ...

    @property
    @abstractmethod
    def p_item_scheduler(self) -> ItemScheduler: ...

    @abstractmethod
    def update_item[V](self, item: V) -> OnNextAndComplete[V]: ...


@dataclass
class OnCompleted(ABC):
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


type Notification[U, E] = OnNext[U] | OnNextAndComplete[U] | OnCompleted | OnError[E]


@dataclass
class OnNextImpl[U](OnNext[U]):
    item: U
    item_scheduler: ItemScheduler
    observer: RequestObserver

    @property
    @override
    def p_item(self) -> U:
        return self.item

    @property
    @override
    def p_item_scheduler(self) -> ItemScheduler:
        return self.item_scheduler

    @property
    @override
    def p_observer(self) -> RequestObserver:
        return self.observer

    @override
    def update_item[V](self, item: V) -> OnNext[V]:
        return replace(self, item=item)  # pyright: ignore[reportReturnType]


def init_on_next[U](
    item: U,
    item_scheduler: ItemScheduler,
    observer: RequestObserver,
) -> OnNext[U]:
    return OnNextImpl(
        item=item,
        item_scheduler=item_scheduler,
        observer=observer,
    )


@dataclass
class OnNextAndCompleteImpl[U](OnNextAndComplete[U]):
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

    @override
    def update_item[V](self, item: V) -> OnNextAndComplete[V]:
        return replace(self, item=item)  # pyright: ignore[reportReturnType]


def init_on_next_and_complete[U](
    item: U,
    item_scheduler: ItemScheduler,
) -> OnNextAndComplete[U]:
    return OnNextAndCompleteImpl(
        item=item,
        item_scheduler=item_scheduler,
    )


@dataclass
class OnCompletedImpl(OnCompleted):
    item_scheduler: ItemScheduler

    @property
    @override
    def p_item_scheduler(self) -> ItemScheduler:
        return self.item_scheduler


def init_on_completed(
    item_scheduler: ItemScheduler,
) -> OnCompleted:
    return OnCompletedImpl(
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

