
from dataclasses import dataclass
from typing import Never, override

from guzzi_contcert.typing import ContCert
from guzzi_single.abc import (
    Observer as SingleObserver,
    SingleNode,
)
from guzzi_single.typing import Notification, OnError, OnSuccess

from guzzi_flowable.cancellable import init_cancellation_state
from guzzi_flowable.flowable_tree.notifications import init_on_error
from guzzi_flowable.flowable_tree.sources.create.operations import CreateSubscribeArgs
from guzzi_flowable.flowable_tree.base_state import BaseState
from guzzi_flowable.flowable_tree.observer import Observer
from guzzi_flowable.flowable_tree.base_subscribe_args import BaseSubscribeArgs
from guzzi_flowable.flowable_tree.subscription_result import (
    SubscriptionResult,
    init_subscription_result,
)
from guzzi_flowable.flowable_tree.node import FlowableNode


@dataclass
class StopObserver[U, E](SingleObserver[ContCert, Never]):
    observer: Observer[U, E]

    @override
    def notify(self, notification: Notification[ContCert, Never]) -> ContCert:
        match notification:
            case OnSuccess():
                return notification.p_item

            case OnError():
                return self.observer.notify(
                    init_on_error(
                        exception=notification.p_exception,
                        trampoline=notification.p_trampoline,
                        item_scheduler=notification.p_item_scheduler,
                    )
                )


@dataclass(frozen=True)
class Create[S: BaseState, A: BaseSubscribeArgs, U, E](FlowableNode[S, A, U, E]):
    source: SingleNode[S, CreateSubscribeArgs[U, E], ContCert, Never]

    @override
    def unsafe_subscribe(
        self,
        state: S,
        observer: Observer[U, E],
        args: A,
    ) -> tuple[S, SubscriptionResult]:
        cancellable = init_cancellation_state()

        state, cert = self.source.subscribe(
            state=state,
            observer=StopObserver(
                observer=observer,
            ),
            args=CreateSubscribeArgs(
                virtual_count=args.p_virtual_count,
                async_index=args.p_async_index,
                cancellation=cancellable,
                flowable_observer=observer,
                scheduler=args.p_scheduler,
                lambda_stack=args.p_lambda_stack,
            ),
        )

        result = init_subscription_result(
            cancellable=cancellable,
            certificate=cert,
        )

        return state, result

    @override
    def discover(self, state: S) -> S:
        return self.source.discover(state)

    @override
    def assign_virtual_count(
        self,
        state: S,
        virtual_count: int,
        async_index: int,
    ) -> S:
        return self.source.assign_virtual_count(state, virtual_count, async_index)


def init_create[S: BaseState, A: BaseSubscribeArgs, U, E](
    source: SingleNode[S, CreateSubscribeArgs[U, E], ContCert, Never],
):
    return Create[S, A, U, E](
        source=source,
    )
