from dataclasses import dataclass, field
from typing import Callable, override

from guzzi_reactive_primitives.typing import BaseState, BaseSubscribeArgs

from guzzi_lambdatrace import capture_lambda_frame, capture_lambda_trace_error
from guzzi_lambdatrace.typing import LambdaFrame, LambdaTraceError
from guzzi_contcert.typing import ContCert

from guzzi_single.single_tree.notifications import (
    Notification,
    OnError,
    OnSuccess,
    init_on_error,
)
from guzzi_single.single_tree.node import SingleChildSingleNode, SingleNode
from guzzi_single.single_tree.observer import Observer
from guzzi_reactive_primitives.subscription_result import SubscriptionResult

type E3[E] = E | LambdaTraceError


@dataclass(frozen=True)
class FlatMapObserver[S: BaseState, A: BaseSubscribeArgs, U1, U2, E1, E2](Observer[U1, E1]):
    downstream: Observer[U2, E3[E1 | E2]]
    func: Callable[[U1], SingleNode[S, A, U2, E2]]
    state: S
    args: A

    @override
    def notify(self, notification: Notification[U1, E1]) -> ContCert:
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
                    return self.downstream.notify(n_notification)

                state = self.state.derive_state(
                    item_scheduler=notification.p_item_scheduler,
                )

                # subscribe inner continuation monad
                try:
                    state = inner.discover(state)

                    state = inner.assign(
                        state=state,
                        value=self.args,
                    )

                    state, result = inner.subscribe(
                        state=state,
                        observer=self.downstream,
                        args=self.args,
                    )

                    # TODO: what about result.cancellable

                    return result.certificate

                except Exception as exception:
                    error = capture_lambda_trace_error(
                        exception=exception,
                        lambda_trace=self.args.p_lambda_stack,
                    )
                    n_notification = init_on_error(
                        exception=error,
                        item_scheduler=notification.p_item_scheduler,
                    )
                    return self.downstream.notify(n_notification)

            case OnError():
                return self.downstream.notify(notification)


@dataclass(frozen=True)
class FlatMap[S: BaseState, A: BaseSubscribeArgs, U, V, E0, E1](
    SingleChildSingleNode[S, A, U, V, E0, E3[E1]]
):
    child: SingleNode[S, A, U, E0]
    func: Callable[[U], SingleNode[S, A, V, E1]]
    stack: LambdaFrame = field(repr=False)

    @override
    def __str__(self) -> str:
        return f"flat_map({self.child}, {self.func})"

    """ Implement abstract methods from SingleNode """

    @override
    def subscribe(
        self,
        state: S,
        observer: Observer[V, E3[E1]],
        args: A,
    ) -> tuple[S, SubscriptionResult]:
        return self.child.subscribe(
            state=state,
            observer=FlatMapObserver(
                downstream=observer,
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
    def p_child(self) -> SingleNode[S, A, U, E0]:
        return self.child


def init_flat_map[S: BaseState, A: BaseSubscribeArgs, U, V, E0, E1](
    child: SingleNode[S, A, U, E0],
    func: Callable[[U], SingleNode[S, A, V, E1]],
    index: int | None = None,
) -> FlatMap[S, A, U, V, E0, E1]:
    if index is None:
        index = 0

    return FlatMap(
        child=child,
        func=func,
        stack=capture_lambda_frame(index=index + 1),
    )
