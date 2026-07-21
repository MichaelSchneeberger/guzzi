from __future__ import annotations

from dataclasses import dataclass, field
from logging import Logger
from typing import Callable, override

from guzzi_contcert.typing import ContCert

from guzzi_flowable.flowable_tree.notifications import (
    Notification,
    OnNext,
    OnNextAndComplete,
    OnCompleted,
    OnError,
    init_on_error,
)
from guzzi_flowable.flowable_tree.base_state import BaseState
from guzzi_flowable.flowable_tree.base_subscribe_args import BaseSubscribeArgs
from guzzi_flowable.flowable_tree.observer import Observer
from guzzi_flowable.flowable_tree.subscription_result import SubscriptionResult
from guzzi_flowable.flowable_tree.node import FlowableNode, SingleChildFlowableNode
from guzzi_lambdatrace import capture_composition_trace, format_lambda_trace
from guzzi_lambdatrace.typing import CompositionTrace, LambdaTrace


type Err[E] = E | Exception

@dataclass
class AccumulateObserver[U, V, E](Observer[U, E]):
    observer: Observer[V, Err[E]]
    func: Callable[[V, U], V]
    acc: V
    lambda_trace: LambdaTrace
    lambda_trace_logger: Logger

    @override
    def notify(
        self,
        notification: Notification[U, E],
    ) -> ContCert:
        match notification:
            case OnNext() | OnNextAndComplete():

                try:
                    self.acc = self.func(self.acc, notification.p_item)

                except Exception as exception:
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

                return self.observer.notify(
                    notification.update_item(
                        item=self.acc,
                    )
                )

            case OnCompleted() | OnError():
                return self.observer.notify(notification)


@dataclass(frozen=True)
class AccumulateFlowable[S: BaseState, A: BaseSubscribeArgs, U, V, E](SingleChildFlowableNode[S, A, U, V, Err[E]]):
    child: FlowableNode[S, A, U, E]
    func: Callable[[V, U], V]
    init: V
    stack: CompositionTrace

    @override
    def unsafe_subscribe(
        self,
        state: S,
        observer: Observer[V, Err[E]],
        args: A,
    ) -> tuple[S, SubscriptionResult]:
        return self.child.unsafe_subscribe(
            state=state,
            observer=AccumulateObserver[U, V, E](
                observer=observer,
                func=self.func,
                acc=self.init,
                lambda_trace=args.p_lambda_stack.append(self.stack),
                lambda_trace_logger=state.p_lambda_trace_logger,
            ),
            args=args,
        )

    """ Implement abstract methods from SingleChildFlowableNode """

    @property
    @override
    def p_child(self):
        return self.child


def init_accumulate_flowable[S: BaseState, A: BaseSubscribeArgs, U, V, E](
    child: FlowableNode[S, A, U, E],
    func: Callable[[V, U], V],
    init: V,
    index: int | None = None,
):
    if index is None:
        index = 0

    return AccumulateFlowable[S, A, U, V, E](
        child=child,
        func=func,
        init=init,
        stack=capture_composition_trace(index=index + 1),
    )
