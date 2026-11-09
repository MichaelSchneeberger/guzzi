from dataclasses import dataclass
from typing import Callable, override

from guzzi_reactive_primitives.typing import BaseState, BaseSubscribeArgs

from guzzi_contcert.typing import ContCert

from guzzi_flowable.flowable_tree.operations.flat_map.inner_observer import FlatMapInnerObserver
from guzzi_flowable.flowable_tree.operations.flat_map.request_observer import FlatMapRequestObserver
from guzzi_flowable.flowable_tree.operations.flat_map.state_machine import ActiveState, CompletedState, UnexpectedState, on_completed_outer_transition, on_next_outer_transition
from guzzi_flowable.flowable_tree.node import FlowableNode
from guzzi_flowable.flowable_tree.observer import Observer
from guzzi_flowable.flowable_tree.notifications import (
    Notification,
    OnCompleted,
    OnNext,
    OnNextAndComplete,
    init_on_error,
)
from guzzi_flowable.flowable_tree.operations.flat_map.shared_memory import (
    FlatMapSharedMemory,
)
from guzzi_flowable.flowable_tree.request_notifications import init_request_next
from guzzi_lambdatrace import capture_lambda_trace_error
from guzzi_lambdatrace.typing import LambdaTraceError
from guzzi_single.typing import OnError


type Err[E] = E | LambdaTraceError


@dataclass
class FlatMapObserver[S: BaseState, A: BaseSubscribeArgs, U, V, E1, E2](
    Observer[U, E1]
):
    shared: FlatMapSharedMemory[U, Err[E1 | E2]]
    func: Callable[[U], FlowableNode[S, A, V, E1 | E2]]
    subscription_state: S
    args: A

    @override
    def notify(
        self,
        notification: Notification[U, E1],
    ) -> ContCert:

        match notification:
            case OnNext() | OnNextAndComplete():
                # print(f'outer_on_next({notification.p_item})')

                match notification:
                    case OnNext():
                        is_outer_completed = False
                    case _:
                        is_outer_completed = True

                with self.shared.state_lock:
                    n_state = on_next_outer_transition(
                        state=self.shared.state,
                        is_outer_completed=is_outer_completed,
                    )
                    self.shared.state = n_state

                match n_state:
                    case ActiveState():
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
                            return self.shared.downstream.notify(n_notification)

                        n_subscription_state = self.subscription_state.derive_state(
                            item_scheduler=notification.p_item_scheduler,
                        )

                        # subscribe inner continuation monad
                        try:
                            n_subscription_state = inner.discover(n_subscription_state)

                            n_subscription_state = inner.assign(
                                state=n_subscription_state,
                                value=self.args,
                            )

                            request_observer = FlatMapRequestObserver(
                                shared=self.shared,
                            )

                            inner_observer = FlatMapInnerObserver(
                                request_observer=request_observer,
                                shared=self.shared,
                                id=n_state.subscription_counter,
                            )

                            n_state, result = inner.unsafe_subscribe(
                                state=n_subscription_state,
                                observer=inner_observer,
                                args=self.args,
                            )

                            # todo: what about result.cancellable

                            match notification:
                                case OnNext():
                                    cert = notification.p_observer.notify(
                                        init_request_next(item_scheduler=notification.p_item_scheduler)
                                    )
                                    self.shared.certs.append(cert)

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
                            return self.shared.downstream.notify(n_notification)

                    case UnexpectedState(msg):
                        raise Exception(msg)

            case OnCompleted():
                # print('outer_on_completed()')

                with self.shared.state_lock:
                    n_state = on_completed_outer_transition(
                        state=self.shared.state,
                    )
                    self.shared.state = n_state

                match n_state:
                    case ActiveState():
                        return self.shared.certs.pop()

                    case CompletedState():
                        return self.shared.downstream.notify(notification)

                    case _:
                        raise Exception()

            case OnError():
                raise Exception()
