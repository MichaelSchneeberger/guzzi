from abc import ABC
from dataclasses import dataclass
from typing import Never, override

from guzzi_contcert.typing import ContCert
from guzzi_reactive_primitives.typing import BaseState, ItemScheduler
from guzzi_single import init_on_success, init_single
from guzzi_single.typing import (
    Observer as SingleObserver,
)
from guzzi_single.abc import (
    SingleLeave,
    Single,
    SubscribeArgsImpl,
)

from guzzi_flowable.flowable_tree.request_notifications import RequestNotification
from guzzi_flowable.flowable_tree.request_observer import RequestObserver
from guzzi_flowable.flowable_tree.notifications import (
    init_on_completed,
    init_on_next,
    init_on_next_and_complete,
    init_on_error,
)
from guzzi_flowable.flowable_tree.observer import Observer


@dataclass(frozen=True)
class CreateSingleSubscribeArgs[U, E](SubscribeArgsImpl, ABC):
    flowable_observer: Observer[U, E]


@dataclass
class CreateObserver(RequestObserver):
    observer: SingleObserver[None, Never]

    @override
    def notify(
        self,
        notification: RequestNotification,
    ) -> ContCert:
        return self.observer.notify(
            init_on_success(
                item=None,
                item_scheduler=notification.p_item_scheduler,
            )
        )


@dataclass(frozen=True)
class OnNextSingleLeave[S: BaseState, U, E](
    SingleLeave[S, CreateSingleSubscribeArgs[U, E], None, Never]
):
    item: U

    @override
    def _subscribe(
        self,
        state: S,
        observer: SingleObserver[None, Never],
        args: CreateSingleSubscribeArgs[U, E],
        item_scheduler: ItemScheduler,
    ) -> ContCert:
        return args.flowable_observer.notify(
            init_on_next(
                item=self.item,
                item_scheduler=item_scheduler,
                observer=CreateObserver(observer),
            )
        )


class init_create_on_next[S: BaseState, E]:
    def __new__[U](
        cls,
        item: U,
    ) -> Single[S, CreateSingleSubscribeArgs[U, E], None, Never]:
        return init_single(child=OnNextSingleLeave[S, U, E](item=item))


@dataclass(frozen=True)
class OnNextAndCompletedSingleLeave[S: BaseState, U, E](
    SingleLeave[S, CreateSingleSubscribeArgs[U, E], ContCert, Never]
):
    item: U

    @override
    def _subscribe(
        self,
        state: S,
        observer: SingleObserver[ContCert, Never],
        args: CreateSingleSubscribeArgs[U, E],
        item_scheduler: ItemScheduler,
    ) -> ContCert:
        return observer.notify(
            init_on_success(
                item=args.flowable_observer.notify(
                    init_on_next_and_complete(
                        item=self.item,
                        item_scheduler=item_scheduler,
                    )
                ),
                item_scheduler=item_scheduler,
            ),
        )


class init_create_on_next_and_completed[S: BaseState, E]:
    def __new__[U](
        cls, item: U
    ) -> Single[S, CreateSingleSubscribeArgs[U, E], ContCert, Never]:
        return init_single(child=OnNextAndCompletedSingleLeave[S, U, E](item=item))


@dataclass(frozen=True)
class OnCompletedSingleLeave[S: BaseState, U, E](
    SingleLeave[S, CreateSingleSubscribeArgs[U, E], ContCert, E]
):
    @override
    def _subscribe(
        self,
        state: S,
        observer: SingleObserver[ContCert, Never],
        args: CreateSingleSubscribeArgs[U, E],
        item_scheduler: ItemScheduler,
    ) -> ContCert:
        return observer.notify(
            init_on_success(
                item=args.flowable_observer.notify(
                    init_on_completed(
                        item_scheduler=item_scheduler,
                    )
                ),
                item_scheduler=item_scheduler,
            ),
        )


class init_create_on_completed[S: BaseState, U, E]:
    def __new__(cls) -> Single[S, CreateSingleSubscribeArgs[U, E], ContCert, E]:
        return init_single(child=OnCompletedSingleLeave[S, U, E]())


@dataclass(frozen=True)
class OnErrorSingleLeave[S: BaseState, U, E](
    SingleLeave[S, CreateSingleSubscribeArgs[U, E], ContCert, E]
):
    error: E

    @override
    def _subscribe(
        self,
        state: S,
        observer: SingleObserver[ContCert, Never],
        args: CreateSingleSubscribeArgs[U, E],
        item_scheduler: ItemScheduler,
    ) -> ContCert:
        return observer.notify(
            init_on_success(
                item=args.flowable_observer.notify(
                    init_on_error(
                        exception=self.error,
                        item_scheduler=item_scheduler,
                    )
                ),
                item_scheduler=item_scheduler,
            ),
        )


class init_create_on_error[S: BaseState, U]:
    def __new__[E](
        cls, error: E
    ) -> Single[S, CreateSingleSubscribeArgs[U, E], ContCert, E]:
        return init_single(child=OnCompletedSingleLeave[S, U, E]())
