from dataclasses import dataclass
from threading import Lock
from typing import Callable, override

from guzzi_reactive_primitives.typing import Cancellable, SubscriptionResult
from guzzi_contcert.typing import ContCert
from guzzi_lambdatrace import capture_lambda_trace_error
from guzzi_lambdatrace.typing import LambdaTraceError

from guzzi_multicast.multicast_tree.basestate import BaseState
from guzzi_multicast.multicast_tree.node import MulticastNode
from guzzi_multicast.multicast_tree.notifications import (
    NotificationNext,
    NotificationNextAndComplete,
    NotificationTerminate,
    init_on_error,
)
from guzzi_multicast.multicast_tree.observer import Observer


type Err[E] = E | LambdaTraceError


@dataclass
class FlatMapState:
    pass


@dataclass
class ActiveState(FlatMapState):
    # subscribed_ids: tuple[int, ...]
    active_ids: tuple[int, ...]


@dataclass
class TerminatedState(FlatMapState):
    assigned_ids: dict[int, int]

def terminate_transition(state: ActiveState):
    active_ids = state.active_ids

    assigned_ids = {
        id: idx
        for idx, id in enumerate(
            iter_id
            for iter_id in active_ids
            if iter_id != id and iter_id not in active_ids
        )
    }

    return TerminatedState(assigned_ids=assigned_ids)


@dataclass
class FlatMapObserver[S: BaseState, A, U, V, R, E: LambdaTraceError](Observer[U, R, E]):
    downstream: Observer[V, R, E]
    func: Callable[[U], MulticastNode[S, A, V, R, E]]
    subscription_state: S
    args: A
    state: FlatMapState
    state_lock: Lock
    certs: list[ContCert]
    cancellables: dict[int, Cancellable]

    @override
    def notify_next(
        self,
        notification: NotificationNext[U],
    ) -> R:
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
            # TODO: Cancel upstream observables

        n_state = self.subscription_state.derive_state(notification.p_item_scheduler)

        # subscribe inner continuation monad
        try:
            lifted_index = inner.get_lift_index()

            # TODO: return a subscription instead of subscribing directly
            # To obtain a certificate, schedule a task on the trampoline
            # that retrieves the certificate from the subscription
            state, result = inner.unsafe_subscribe(
                state=state,
                observer=self.observer,
                args=self.args,
            )

            # TODO: what about result.cancellable
            # return result.certificate
            self.certs.append(result.certificate)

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

    # @override
    # def notify_next_and_complete(
    #     self,
    #     notification: NotificationNextAndComplete[U, E],
    # ) -> tuple[R, ContCert]:
    #
    #     with self.state_lock:
    #         prev_state = self.state
    #         self.state = TerminatedState()
    #
    #     match prev_state:
    #         case ActiveState(active_ids=active_ids):
    #             # TODO: This call must be synchronized
    #             cert = self.downstream.notify_last(n_notification)
    #
    #     return self.observer.notify(notification)

    @override
    def notify_last(
        self,
        notification: NotificationTerminate[U, E],
    ) -> ContCert:

        with self.state_lock:
            n_state = terminate_transition(self.state)
            self.state = n_state

        # TODO: This call must be synchronized
        cert = self.downstream.notify_last(notification)

        # certs = self.certs + [cert]
        self.certs.append(cert)

        for id, idx in n_state.assigned_ids.items():
            self.cancellables[id].cancel(self.certs[idx], item_scheduler=notification.p_item_scheduler)

        # return self.observer.notify(notification)


@dataclass
class FlatMapNode[S, A, U, V, R, E](MulticastNode[S, A, V, R, E]):
    source: MulticastNode[S, A, U, R, E]
    func: Callable[[U], MulticastNode[S, A, V, R, E]]

    @override
    def get_lift_index(self) -> int:
        return self.source.get_lift_index()

    @override
    def unsafe_subscribe(
        self,
        state: S,
        observer: Observer[V, R, E],
        args: A,
    ) -> tuple[S, SubscriptionResult]:
        """
        state: object that is passed through the entire tree structure
        """

        observer = FlatMapObserver[S, A, U, V, R, E](
            func=func,
            downstream=observer,
            subscription_state=state,
            args=args,
            state=ActiveState(),
            state_lock=Lock(),
            certs=[],
        )
