
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import override

from guzzi_scheduler.typing import LoopLikeScheduler, Trampoline


@dataclass
class OnSuccess[U](ABC):
    @property
    @abstractmethod
    def p_item(self) -> U: ...

    @property
    @abstractmethod
    def p_trampoline(self) -> Trampoline: ...

    @property
    @abstractmethod
    def p_item_scheduler(self) -> LoopLikeScheduler: ...


@dataclass
class OnError[E](ABC):
    @property
    @abstractmethod
    def p_exception(self) -> E: ...

    @property
    @abstractmethod
    def p_trampoline(self) -> Trampoline: ...

    @property
    @abstractmethod
    def p_item_scheduler(self) -> LoopLikeScheduler: ...


type Notification[U, E] = (
    OnSuccess[U] | OnError[E]
)


@dataclass
class OnSuccessImpl[U](OnSuccess[U]):
    item: U
    trampoline: Trampoline
    item_scheduler: LoopLikeScheduler

    @property
    @override
    def p_item(self) -> U:
        return self.item

    @property
    @override
    def p_trampoline(self) -> Trampoline:
        return self.trampoline

    @property
    @override
    def p_item_scheduler(self) -> LoopLikeScheduler:
        return self.item_scheduler



def init_on_success[U](
    item: U,
    trampoline: Trampoline,
    item_scheduler: LoopLikeScheduler,
) -> OnSuccess[U]:
    return OnSuccessImpl(
        item=item,
        trampoline=trampoline,
        item_scheduler=item_scheduler,
    )


@dataclass
class OnErrorImpl[E](OnError[E]):
    exception: E
    trampoline: Trampoline
    item_scheduler: LoopLikeScheduler

    @property
    @override
    def p_exception(self) -> E:
        return self.exception

    @property
    @override
    def p_trampoline(self) -> Trampoline:
        return self.trampoline

    @property
    @override
    def p_item_scheduler(self) -> LoopLikeScheduler:
        return self.item_scheduler



def init_on_error[E](
    exception: E,
    trampoline: Trampoline,
    item_scheduler: LoopLikeScheduler,
) -> OnError[E]:
    return OnErrorImpl(
        exception=exception,
        trampoline=trampoline,
        item_scheduler=item_scheduler,
    )
