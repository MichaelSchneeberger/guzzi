
from abc import ABC
from dataclasses import dataclass
from typing import Never, override


from guzzi_contcert.typing import ContCert
from guzzi_flowable.flowable_tree.request_notifications import RequestNotification
from guzzi_flowable.flowable_tree.request_observer import RequestObserver
from guzzi_scheduler.typing import LoopLikeScheduler, Trampoline
import guzzi_single as gs
from guzzi_single.typing import (
    Observer as SingleObserver,
)
from guzzi_single.abc import (
    SingleLeave,
    Single,
)
from guzzi_single.impl import (
    BaseSubscribeArgsImpl,
)

from guzzi_flowable.flowable_tree.notifications import (
    init_on_completed,
    init_on_next,
    init_on_next_and_complete,
)
from guzzi_flowable.flowable_tree.base_state import BaseState
from guzzi_flowable.flowable_tree.observer import Observer


@dataclass
class CreateSubscribeArgs[U, E](BaseSubscribeArgsImpl, ABC):
    flowable_observer: Observer[U, E]


@dataclass
class CreateObserver(RequestObserver):
    observer: SingleObserver[None, Never]

    @override
    def notify(
        self,
        notification: RequestNotification,
    ) -> ContCert:
        return self.observer.notify(gs.init_on_success(
            item=None,
            item_scheduler=notification.p_item_scheduler,
            trampoline=notification.p_trampoline,
        ))


@dataclass(frozen=True)
class OnNextSingleLeave[S: BaseState, U, E](
    SingleLeave[S, CreateSubscribeArgs[U, E], None, Never]
):
    item: U

    @override
    def _subscribe(
        self,
        state: S,
        observer: SingleObserver[None, Never],
        args: CreateSubscribeArgs[U, E],
        trampoline: Trampoline,
        item_scheduler: LoopLikeScheduler,
    ) -> ContCert:
        cert = args.flowable_observer.notify(
            init_on_next(
                item=self.item,
                trampoline=trampoline,
                item_scheduler=item_scheduler,
                observer=CreateObserver(observer),
            )
        )
        return cert


def init_on_next_rx_single[S: BaseState, U, E](
    item: U,
) -> Single[S, CreateSubscribeArgs[U, E], None, Never]:
    return gs.init_single(
        child=OnNextSingleLeave[S, U, E](item=item)
    )


@dataclass(frozen=True)
class OnNextAndCompletedSingleLeave[S: BaseState, U, E](
    SingleLeave[S, CreateSubscribeArgs[U, E], ContCert, Never]
):
    item: U

    @override
    def _subscribe(
        self,
        state: S,
        observer: SingleObserver[ContCert, Never],
        args: CreateSubscribeArgs[U, E],
        trampoline: Trampoline,
        item_scheduler: LoopLikeScheduler,
    ) -> ContCert:
        cert = args.flowable_observer.notify(
            init_on_next_and_complete(
                item=self.item,
                trampoline=trampoline,
                item_scheduler=item_scheduler,
            )
        )
        return observer.notify(
            gs.init_on_success(
                item=cert,
                trampoline=trampoline,
                item_scheduler=item_scheduler,
            ),
        )


class init_on_next_and_complete_rx_single[S: BaseState, U, E]:
    def __new__(
        cls, item: U
    ) -> Single[S, CreateSubscribeArgs[U, E], ContCert, Never]:
        return gs.init_single(
            child=OnNextAndCompletedSingleLeave[S, U, E](item=item)
        )


@dataclass(frozen=True)
class OnCompletedSingleLeave[S: BaseState, U, E](
    SingleLeave[S, CreateSubscribeArgs[U, E], ContCert, E]
):
    @override
    def _subscribe(
        self,
        state: S,
        observer: SingleObserver[ContCert, Never],
        args: CreateSubscribeArgs[U, E],
        trampoline: Trampoline,
        item_scheduler: LoopLikeScheduler,
    ) -> ContCert:
        cert = args.flowable_observer.notify(
            init_on_completed(
                trampoline=trampoline,
                item_scheduler=item_scheduler,
            )
        )

        return observer.notify(
            gs.init_on_success(
                item=cert,
                trampoline=trampoline,
                item_scheduler=item_scheduler,
            ),
        )


class init_on_completed_rx_single[S: BaseState, U, E]:
    def __new__(cls) -> Single[S, CreateSubscribeArgs[U, E], ContCert, E]:
        return gs.init_single(
            child=OnCompletedSingleLeave[S, U, E]()
        )
