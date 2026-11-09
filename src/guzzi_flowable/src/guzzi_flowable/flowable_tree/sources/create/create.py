from dataclasses import dataclass
from typing import Never, override

from guzzi_reactive_primitives.typing import BaseState, BaseSubscribeArgs

from guzzi_contcert.typing import ContCert
from guzzi_single.abc import (
    Observer as SingleObserver,
    SingleNode,
)

from guzzi_reactive_primitives.cancellable import init_cancellation_state
from guzzi_reactive_primitives.subscription_result import (
    SubscriptionResult,
    init_subscription_result,
)
from guzzi_single.typing import Notification, OnError, OnSuccess
from guzzi_flowable.flowable_tree.notifications import init_on_error
from guzzi_flowable.flowable_tree.sources.create.operations import (
    CreateSingleSubscribeArgs,
)
from guzzi_flowable.flowable_tree.observer import Observer
from guzzi_flowable.flowable_tree.node import FlowableLeave


@dataclass
class StopObserver[U, E](SingleObserver[ContCert, E]):
    observer: Observer[U, E]

    @override
    def notify(self, notification: Notification[ContCert, E]) -> ContCert:
        match notification:
            case OnSuccess():
                return notification.p_item

            case OnError():
                return self.observer.notify(
                    init_on_error(
                        exception=notification.p_exception,
                        item_scheduler=notification.p_item_scheduler,
                    )
                )


@dataclass(frozen=True)
class Create[S: BaseState, A: BaseSubscribeArgs, U, E](FlowableLeave[S, A, U, E]):
    source: SingleNode[S, CreateSingleSubscribeArgs[U, E], ContCert, E]

    @override
    def unsafe_subscribe(
        self,
        state: S,
        observer: Observer[U, E],
        args: A,
    ) -> tuple[S, SubscriptionResult]:
        cancellable = init_cancellation_state()

        state, result = self.source.subscribe(
            state=state,
            observer=StopObserver(
                observer=observer,
            ),
            args=CreateSingleSubscribeArgs(
                virtual_count=args.p_virtual_count,
                async_index=args.p_async_index,
                flowable_observer=observer,
                scheduler=args.p_scheduler,
                lambda_stack=args.p_lambda_stack,
                task_observers={},
                mutexes={},
                arg_count=0,
            ),
        )

        result = init_subscription_result(
            cancellable=cancellable,
            certificate=result.certificate,
        )

        return state, result


class init_create[A: BaseSubscribeArgs]:
    def __new__[S: BaseState, U, E](
        cls,
        source: SingleNode[S, CreateSingleSubscribeArgs[U, E], ContCert, E],
    ):
        return Create[S, A, U, E](
            source=source,
        )
