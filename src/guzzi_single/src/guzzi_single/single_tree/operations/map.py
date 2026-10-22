from dataclasses import dataclass, field
from typing import Callable, override

from guzzi_lambdatrace import capture_lambda_frame, capture_lambda_trace_error
from guzzi_lambdatrace.typing import LambdaFrame, LambdaTraceError
from guzzi_contcert.typing import ContCert

from guzzi_single.single_tree.notifications import (
    Notification,
    OnError,
    OnSuccess,
    init_on_error,
    init_on_success,
)
from guzzi_single.single_tree.base_state import BaseState
from guzzi_single.single_tree.node import SingleChildSingleNode, SingleNode
from guzzi_single.single_tree.base_subscribe_args import BaseSubscribeArgs
from guzzi_single.single_tree.observer import Observer
from guzzi_single.single_tree.subscription_result import SubscriptionResult

type Err[E] = E | LambdaTraceError


@dataclass(frozen=True)
class MapObserver[S: BaseState, A: BaseSubscribeArgs, U, V, E0, E1](Observer[U, E0]):
    observer: Observer[V, Err[E0 | E1]]
    func: Callable[[U], V]
    state: S
    args: A

    @override
    def notify(self, notification: Notification[U, E0]) -> ContCert:
        match notification:
            case OnSuccess():
                # apply mapping function
                try:
                    inner = self.func(notification.p_item)

                except Exception as exception:
                    error = capture_lambda_trace_error(
                        exception=exception,
                        lambda_trace=self.args.p_lambda_stack,
                    )
                    n_notification = init_on_error(
                        exception=error,
                        item_scheduler=notification.p_item_scheduler,
                    )
                    return self.observer.notify(n_notification)

                else:
                    return self.observer.notify(
                        init_on_success(
                            item=inner,
                            item_scheduler=notification.p_item_scheduler,
                        )
                    )

            case OnError():
                return self.observer.notify(notification)


@dataclass(frozen=True)
class Map[S: BaseState, A: BaseSubscribeArgs, U, V, E](
    SingleChildSingleNode[S, A, U, V, E, Err[E]]
):
    child: SingleNode[S, A, U, E]
    func: Callable[[U], V]
    stack: LambdaFrame = field(repr=False)

    @override
    def __str__(self) -> str:
        return f"flat_map({self.child}, {self.func})"

    """ Implement abstract methods from SingleNode """

    @override
    def subscribe(
        self,
        state: S,
        observer: Observer[V, Err[E]],
        args: A,
    ) -> tuple[S, SubscriptionResult]:
        return self.child.subscribe(
            state=state,
            observer=MapObserver(
                observer=observer,
                func=self.func,
                state=state,
                args=args.update_basics(
                    lambda_stack=args.p_lambda_stack.append(self.stack),
                ),
            ),
            args=args,
        )

    """ Implement abstract methods from SingleChildSingleNode """

    @property
    @override
    def p_child(self) -> SingleNode[S, A, U, E]:
        return self.child


def init_map[S: BaseState, A: BaseSubscribeArgs, U, V, E](
    child: SingleNode[S, A, U, E],
    func: Callable[[U], V],
    index: int | None = None,
) -> Map[S, A, U, V, E]:
    if index is None:
        index = 0

    return Map(
        child=child,
        func=func,
        stack=capture_lambda_frame(index=index + 1),
    )
