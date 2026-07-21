from __future__ import annotations

from dataclasses import dataclass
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
from guzzi_flowable.flowable_tree.observer import Observer
from guzzi_flowable.flowable_tree.base_subscribe_args import BaseSubscribeArgs
from guzzi_flowable.flowable_tree.subscription_result import SubscriptionResult
from guzzi_flowable.flowable_tree.node import FlowableNode, SingleChildFlowableNode
from guzzi_lambdatrace import capture_composition_trace, format_lambda_trace
from guzzi_lambdatrace.typing import CompositionTrace, LambdaTrace


type Err[E] = E | Exception


@dataclass
class TapObserver[U, E](Observer[U, E]):
    observer: Observer[U, Err[E]]
    on_next_func: Callable[[U], None] | None
    on_next_and_complete_func: Callable[[U], None] | None
    on_completed_func: Callable[[], None] | None
    on_error_func: Callable[[E], None] | None
    lambda_trace: LambdaTrace
    lambda_trace_logger: Logger

    @override
    def notify(
        self,
        notification: Notification[U, E],
    ) -> ContCert:
        def handle_error(
            notification: Notification[U, E], exception: Exception
        ) -> ContCert:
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
                if self.on_next_func:
                    try:
                        self.on_next_func(notification.p_item)
                    except Exception as exception:
                        return handle_error(notification, exception)

                return self.observer.notify(notification)

            case OnNextAndComplete():
                if self.on_next_and_complete_func:
                    try:
                        self.on_next_and_complete_func(notification.p_item)
                    except Exception as exception:
                        return handle_error(notification, exception)
                else:
                    if self.on_next_func:
                        try:
                            self.on_next_func(notification.p_item)
                        except Exception as exception:
                            return handle_error(notification, exception)

                    if self.on_completed_func:
                        try:
                            self.on_completed_func()
                        except Exception as exception:
                            return handle_error(notification, exception)

                return self.observer.notify(notification)

            case OnCompleted():
                if self.on_completed_func:
                    try:
                        self.on_completed_func()
                    except Exception as exception:
                        return handle_error(notification, exception)

                return self.observer.notify(notification)

            case OnError():
                if self.on_error_func:
                    try:
                        self.on_error_func(notification.p_exception)
                    except Exception as exception:
                        tb = format_lambda_trace(
                            lambda_stack=self.lambda_trace, exception=exception
                        )
                        self.lambda_trace_logger.error(tb)

                return self.observer.notify(notification)


@dataclass(frozen=True)
class TapFlowable[S: BaseState, A: BaseSubscribeArgs, U, E](SingleChildFlowableNode[S, A, U, U, Err[E]]):
    child: FlowableNode[S, A, U, E]
    on_next: Callable[[U], None] | None
    on_next_and_complete: Callable[[U], None] | None
    on_completed: Callable[[], None] | None
    on_error: Callable[[E], None] | None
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
            observer=TapObserver[U, E](
                observer=observer,
                on_next_func=self.on_next,
                on_next_and_complete_func=self.on_next_and_complete,
                on_completed_func=self.on_completed,
                on_error_func=self.on_error,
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


def init_tap_flowable[S: BaseState, A: BaseSubscribeArgs, U, E](
    child: FlowableNode[S, A, U, E],
    on_next: Callable[[U], None] | None = None,
    on_next_and_complete: Callable[[U], None] | None = None,
    on_completed: Callable[[], None] | None = None,
    on_error: Callable[[E], None] | None = None,
    index: int | None = None,
):
    if index is None:
        index = 0

    return TapFlowable(
        child=child,
        on_next=on_next,
        on_next_and_complete=on_next_and_complete,
        on_completed=on_completed,
        on_error=on_error,
        stack=capture_composition_trace(index=index + 1),
    )
