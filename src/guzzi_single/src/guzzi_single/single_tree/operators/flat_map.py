from dataclasses import dataclass
from typing import Callable, override

from guzzi_lambdatrace import capture_stack_summary, format_lambda_traceback
from guzzi_lambdatrace.typing import LambdaStackSummary, NamedStackSummary
from guzzi_contcert.typing import ContCert

from guzzi_single.single_tree.notifications import Notification, OnError, OnSuccess, init_on_error
from guzzi_single.single_tree.state import State
from guzzi_single.single_tree.node import SingleChildSingleNode, SingleNode
from guzzi_single.single_tree.subscribe_args import SubscribeArgs
from guzzi_single.single_tree.observer import Observer

type Err[E] = E | Exception

@dataclass(frozen=True)
class FlatMapObserver[S: State, A: SubscribeArgs, U, V, E0, E1](Observer[U, E0]):
    observer: Observer[V, Err[E0 | E1]]
    func: Callable[[U], SingleNode[S, A, V, E0 | E1]]
    # lambda_stack: LambdaStackSummary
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
                    tb = format_lambda_traceback(lambda_stack=self.args.lambda_stack, exception=exception)
                    self.state.p_lambda_trace_logger.error(tb)

                    n_notification = init_on_error(
                        exception=exception,
                        trampoline=notification.p_trampoline,
                        item_scheduler=notification.p_item_scheduler,
                    )
                    return self.observer.notify(n_notification)

                state = self.state.update_item_scheduler(
                    scheduler=notification.p_item_scheduler,
                )

                # subscribe inner continuation monad
                try:
                    state = inner.discover(state)

                    state = inner.assign_virtual_count(
                        state=state,
                        virtual_count=self.args.virtual_count,
                        async_index=self.args.async_index,
                    )

                    state, certificate = inner.subscribe(
                        state=state,
                        observer=self.observer,
                        args=self.args,
                    )

                except Exception as exception:
                    tb = format_lambda_traceback(lambda_stack=self.args.lambda_stack, exception=exception)
                    self.state.p_lambda_trace_logger.error(tb)

                    n_notification = init_on_error(
                        exception=exception,
                        trampoline=notification.p_trampoline,
                        item_scheduler=notification.p_item_scheduler,
                    )
                    return self.observer.notify(n_notification)

                return certificate

            case OnError():
                # n_notification: Notification[V, Err[E1]] = notification
                return self.observer.notify(notification)



@dataclass(frozen=True)
class FlatMap[S: State, A: SubscribeArgs, U, V, E0, E1](SingleChildSingleNode[S, A, U, V, E0, Err[E1]]):
    child: SingleNode[S, A, U, E0]
    func: Callable[[U], SingleNode[S, A, V, E1]]
    stack: NamedStackSummary

    @override
    def __str__(self) -> str:
        return f"flat_map({self.child}, {self.func})"

    """ Implement abstract methods from RxSingleNode """

    @override
    def subscribe(
        self,
        state: S,
        observer: Observer[V, Err[E1]],
        args: A,
    ) -> tuple[S, ContCert]:
        n_args = args.copy(
            lambda_stack=args.lambda_stack.append(self.stack),
        )
        return self.child.subscribe(
            state=state,
            observer=FlatMapObserver(
                observer=observer,
                func=self.func,
                # lambda_stack=args.lambda_stack.append(self.stack),
                state=state,
                args=n_args,
            ),
            args=n_args,
        )

    """ Implement abstract methods from SingleChildRxSingleNode """

    @property
    @override
    def p_child(self) -> SingleNode[S, A, U, E0]:
        return self.child


def init_flat_map[S: State, A: SubscribeArgs, U, V, E0, E1](
    child: SingleNode[S, A, U, E0],
    func: Callable[[U], SingleNode[S, A, V, E1]],
    index: int | None = None,
) -> FlatMap[S, A, U, V, E0, E1]:
    if index is None:
        index = 0

    return FlatMap(
        child=child,
        func=func,
        stack=capture_stack_summary(index=index + 1),
    )

