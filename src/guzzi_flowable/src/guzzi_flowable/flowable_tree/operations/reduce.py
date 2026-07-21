from __future__ import annotations

from dataclasses import dataclass
from logging import Logger
from typing import Callable, override

from guzzi_contcert.typing import ContCert
from guzzi_lambdatrace import capture_composition_trace, format_lambda_trace
from guzzi_lambdatrace.typing import CompositionTrace, LambdaTrace
import guzzi_single as gs
from guzzi_flowable.flowable_tree.notifications import (
    Notification,
    OnNext,
    OnNextAndComplete,
    OnCompleted,
    OnError,
    init_on_next_and_complete,
    init_on_error,
)

from guzzi_flowable.flowable_tree.base_state import BaseState
from guzzi_flowable.flowable_tree.observer import Observer
from guzzi_flowable.flowable_tree.base_subscribe_args import BaseSubscribeArgs
from guzzi_flowable.flowable_tree.subscription_result import SubscriptionResult
from guzzi_flowable.flowable_tree.node import FlowableNode, SingleChildFlowableNode


type Err[E] = E | Exception

@dataclass
class ReduceObserver[U, E](Observer[U, E]):
    observer: Observer[U, Err[E]]
    func: Callable[[U, U], U]
    is_first: bool
    acc: U | None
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
                    if self.is_first:
                        self.is_first = False
                        self.acc = notification.p_item
                    else:
                        assert self.acc is not None
                        self.acc = self.func(self.acc, notification.p_item)
                except Exception as exception:
                    return handle_error(notification, exception)

                return notification.p_observer.notify(
                    gs.init_on_success(
                        item=None,
                        trampoline=notification.p_trampoline,
                        item_scheduler=notification.p_item_scheduler,
                    )
                )

            case OnNextAndComplete():
                try:
                    if self.is_first:
                        n_item = notification.p_item
                    else:
                        assert self.acc is not None
                        n_item = self.func(self.acc, notification.p_item)
                except Exception as exception:
                    return handle_error(notification, exception)

                return self.observer.notify(
                    init_on_next_and_complete(
                        item=n_item,
                        trampoline=notification.p_trampoline,
                        item_scheduler=notification.p_item_scheduler,
                    )
                )

            case OnCompleted():
                if self.is_first:
                    # Empty sequence
                    return handle_error(notification, Exception("Reduce: empty sequence"))

                assert self.acc is not None
                return self.observer.notify(
                    init_on_next_and_complete(
                        item=self.acc,
                        trampoline=notification.p_trampoline,
                        item_scheduler=notification.p_item_scheduler,
                    )
                )

            case OnError():
                return self.observer.notify(notification)



@dataclass(frozen=True)
class ReduceFlowable[S: BaseState, A: BaseSubscribeArgs, U, E](SingleChildFlowableNode[S, A, U, U, Err[E]]):
    child: FlowableNode[S, A, U, E]
    func: Callable[[U, U], U]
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
            observer=ReduceObserver[U, E](
                observer=observer,
                func=self.func,
                is_first=True,
                acc=None,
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


def init_reduce_flowable[S: BaseState, A: BaseSubscribeArgs, U, E](
    child: FlowableNode[S, A, U, E],
    func: Callable[[U, U], U],
    index: int | None = None,
):
    if index is None:
        index = 0

    return ReduceFlowable[S, A, U, E](
        child=child,
        func=func,
        stack=capture_composition_trace(index=index + 1),
    )
