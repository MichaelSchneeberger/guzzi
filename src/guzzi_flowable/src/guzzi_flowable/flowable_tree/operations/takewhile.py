from __future__ import annotations

from dataclasses import dataclass, field
from logging import Logger
from typing import Callable, override

from guzzi_lambdatrace import capture_composition_trace, format_lambda_trace
from guzzi_lambdatrace.typing import CompositionTrace, LambdaTrace

import guzzi_contcert as gc
from guzzi_contcert.typing import ContCert
import guzzi_single as gs

from guzzi_flowable.flowable_tree.base_subscribe_args import BaseSubscribeArgs
from guzzi_flowable.flowable_tree.notifications import (
    Notification,
    OnNext,
    OnNextAndComplete,
    OnCompleted,
    OnError,
    init_on_completed,
    init_on_error,
)

from guzzi_flowable.flowable_tree.base_state import BaseState
from guzzi_flowable.flowable_tree.observer import Observer
from guzzi_flowable.flowable_tree.subscription_result import SubscriptionResult
from guzzi_flowable.flowable_tree.node import FlowableNode, SingleChildFlowableNode


type Err[E] = E | Exception

@dataclass(frozen=True)
class TakeWhileObserver[U, E](Observer[U, E]):
    observer: Observer[U, Err[E]]
    predicate: Callable[[U], bool]
    lambda_trace: LambdaTrace
    lambda_trace_logger: Logger

    @override
    def notify(
        self,
        notification: Notification[U, E],
    ) -> ContCert:

        def handle_error(notification: Notification[U, E], exception: Exception) -> ContCert:
            tb = format_lambda_trace(
                lambda_stack=self.lambda_trace, exception=exception
            )
            self.lambda_trace_logger.error(tb)

            n_notification = init_on_error(
                exception=exception,
                trampoline=notification.p_trampoline,
                item_scheduler=notification.p_item_scheduler,
            )

            return self.observer.notify(n_notification)

        match notification:
            case OnNext():
                try:
                    is_match = self.predicate(notification.p_item)
                except Exception as exception:
                    return handle_error(notification, exception)

                if is_match:
                    return self.observer.notify(notification)
                else:
                    # Notify completion downstream
                    cert1 = self.observer.notify(
                        init_on_completed(
                            trampoline=notification.p_trampoline,
                            item_scheduler=notification.p_item_scheduler,
                        )
                    )
                    # Acknowledge upstream to allow it to finish/be cancelled
                    cert2 = notification.p_observer.notify(
                        gs.init_on_success(
                            item=None,
                            trampoline=notification.p_trampoline,
                            item_scheduler=notification.p_item_scheduler,
                        )
                    )
                    return gc.merge(
                        [cert1, cert2],
                        lambda_trace_logger=self.lambda_trace_logger,
                    )

            case OnNextAndComplete():
                try:
                    is_match = self.predicate(notification.p_item)
                except Exception as exception:
                    return handle_error(notification, exception)

                if is_match:
                    return self.observer.notify(notification)
                else:
                    return self.observer.notify(
                        init_on_completed(
                            trampoline=notification.p_trampoline,
                            item_scheduler=notification.p_item_scheduler,
                        )
                    )

            case OnCompleted() | OnError():
                return self.observer.notify(notification)



@dataclass(frozen=True)
class TakeWhileFlowable[S: BaseState, A: BaseSubscribeArgs, U, E](SingleChildFlowableNode[S, A, U, U, Err[E]]):
    child: FlowableNode[S, A, U, E]
    predicate: Callable[[U], bool]
    stack: CompositionTrace

    @override
    def unsafe_subscribe(
        self,
        state: S,
        observer: Observer[U, Err[E]],
        args: A,
    ) -> tuple[S, SubscriptionResult]:
        return self.child.unsafe_subscribe(
            state=state,
            observer=TakeWhileObserver[U, E](
                observer=observer,
                predicate=self.predicate,
                lambda_trace=args.p_lambda_stack.append(self.stack),
                lambda_trace_logger=state.p_lambda_trace_logger,
            ),
            args=args,
        )

    """ Implement abstract methods from SingleChildFlowableNode """

    @property
    @override
    def p_child(self) -> FlowableNode[S, A, U, E]:
        return self.child


def init_take_while_flowable[S: BaseState, A: BaseSubscribeArgs, U, E](
    child: FlowableNode[S, A, U, E],
    predicate: Callable[[U], bool],
    index: int | None = None,
):
    if index is None:
        index = 0

    return TakeWhileFlowable[S, A, U, E](
        child=child,
        predicate=predicate,
        stack=capture_composition_trace(index=index + 1),
    )
