from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, Self, override

from guzzi_contcert.typing import ContCert, ErrorTrace
from guzzi_scheduler import init_trampoline
from guzzi_scheduler.task import init_task
from guzzi_single.single_tree.base_state import BaseState
from guzzi_single.single_tree.base_subscribe_args import BaseSubscribeArgs
from guzzi_single.single_tree.fan_out.task.cancellable import (
    TaskSubscriptionCancellable,
)
from guzzi_single.single_tree.fan_out.task.observer import TaskObserver
from guzzi_single.single_tree.fan_out.task.state_transitions import (
    subscribe_transition,
)
from guzzi_single.single_tree.fan_out.task.states import (
    ActiveState,
    CancelledState,
    OnErrorState,
    OnSuccessState,
    UnexpectedState,
)
from guzzi_single.single_tree.node import SingleNode
from guzzi_single.single_tree.notifications import init_on_error, init_on_success
from guzzi_single.single_tree.observer import Observer
from guzzi_single.single_tree.subscription_result import SubscriptionResult


class CancelledError:
    pass


class TaskSubscribeArgs(BaseSubscribeArgs, ABC):
    @property
    @abstractmethod
    def p_async_share_observers(
        self,
    ) -> dict[Task[Any, Any, Any, Any], TaskObserver[Any, Any]]:  # pyright: ignore[reportExplicitAny]
        ...

    @abstractmethod
    def update_async_share_observers(
        self,
        observers: dict[
            Task[Any, Any, Any, Any], TaskObserver[Any, Any]  # pyright: ignore[reportExplicitAny]
        ],
    ) -> Self: ...


@dataclass(frozen=True)
class Task[S: BaseState, A: TaskSubscribeArgs, U, E](SingleNode[S, A, U, E]):
    async_index: int
    id: int

    @override
    def discover(self, state: S) -> S:
        return state

    @override
    def assign_virtual_count(
        self,
        state: S,
        virtual_count: int,
        async_index: int,
    ) -> S:
        assert async_index <= self.async_index
        return state

    @override
    def subscribe(
        self,
        state: S,
        observer: Observer[U, E],
        args: A,
    ) -> tuple[S, SubscriptionResult]:
        if self not in args.p_async_share_observers:
            raise Exception(
                "A task must be connected to its source before it can be subscribed."
            )

        task_observer: TaskObserver[U, E] = args.p_async_share_observers[self]
        shared = task_observer.shared
        trampoline = init_trampoline(error_logger=state.p_error_logger.underlying)

        def schedule_subscription():
            def apply_subscribe_transition():
                with shared.state_lock:
                    n_state = subscribe_transition(shared.state, id=self.id)
                    shared.state = n_state

                match n_state:
                    case ActiveState():
                        increase_result = shared.async_translation.increase(
                            virtual_count=args.p_virtual_count,
                            async_index=args.p_async_index,
                        )

                        match increase_result:
                            case ContCert() as cert:
                                return cert
                            case ErrorTrace() as exc:
                                return state.p_error_logger.error(
                                    msg=exc.format(),
                                    virtual_count=args.p_virtual_count,
                                    async_index=args.p_async_index,
                                )

                    # send value from shared memory
                    case OnSuccessState():
                        return observer.notify(
                            init_on_success(  # pyright: ignore[reportArgumentType]
                                item=shared.value,
                                trampoline=trampoline,
                                item_scheduler=state.p_item_scheduler,
                            )
                        )

                    # send exception from shared memory
                    case OnErrorState():
                        return observer.notify(
                            init_on_error(  # pyright: ignore[reportArgumentType]
                                exception=shared.exception,
                                trampoline=trampoline,
                                item_scheduler=state.p_item_scheduler,
                            )
                        )

                    case CancelledState():
                        return observer.notify(
                            init_on_success(  # pyright: ignore[reportArgumentType]
                                item=CancelledError(),
                                trampoline=trampoline,
                                item_scheduler=state.p_item_scheduler,
                            )
                        )

                    case UnexpectedState(msg=msg):
                        return state.p_error_logger.error(
                            msg=msg,
                            virtual_count=args.p_virtual_count,
                            async_index=args.p_async_index,
                        )

            cert = state.p_item_scheduler.schedule(
                init_task(
                    callable=apply_subscribe_transition,
                    virtual_count=args.p_virtual_count,
                    async_index=args.p_async_index,
                    cancellation=None,
                )
            )
            return cert

        cert = state.p_item_scheduler.schedule(
            init_task(
                callable=schedule_subscription,
                virtual_count=args.p_virtual_count,
                async_index=args.p_async_index,
                cancellation=None,
            )
        )

        cancellable = TaskSubscriptionCancellable(
            id=self.id,
            shared=shared,
        )

        return state, SubscriptionResult(
            certificate=cert,
            cancellable=cancellable,
        )
