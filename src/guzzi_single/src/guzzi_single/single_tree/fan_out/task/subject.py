from dataclasses import dataclass
from typing import override

from guzzi_common.abc import ErrorTrace

from guzzi_contcert.typing import ContCert
from guzzi_scheduler import init_trampoline
from guzzi_scheduler.task import init_task
from guzzi_reactive_primitives.base_state import BaseState
from guzzi_single.single_tree.fan_out.task.cancellable import (
    TaskSubscriptionCancellable,
)
from guzzi_single.single_tree.fan_out.task.error import CancelledError
from guzzi_single.single_tree.fan_out.task.observer import TaskObserver
from guzzi_single.single_tree.fan_out.task.states import (
    subscribe_transition,
)
from guzzi_single.single_tree.fan_out.task.states import (
    ActiveState,
    CancelledState,
    OnErrorState,
    OnSuccessState,
    UnexpectedState,
)
from guzzi_single.single_tree.fan_out.task.subscribe_args import (
    TaskCompositeSubscribeArgs,
)
from guzzi_single.single_tree.node import SingleNode
from guzzi_single.single_tree.notifications import init_on_error, init_on_success
from guzzi_single.single_tree.observer import Observer
from guzzi_reactive_primitives.subscription_result import SubscriptionResult


@dataclass(frozen=True)
class TaskSubject[S: BaseState, A: TaskCompositeSubscribeArgs, U, E](
    SingleNode[S, A, U, E]
):
    async_index: int
    id: int

    @override
    def discover(self, state: S) -> S:
        return state

    @override
    def assign(
        self,
        state: S,
        value: A,
    ) -> S:
        assert value.p_async_index <= self.async_index
        return state

    @override
    def subscribe(
        self,
        state: S,
        observer: Observer[U, E],
        args: A,
    ) -> tuple[S, SubscriptionResult]:
        # print(args.p_task_observers)
        if self.id not in args.p_task_observers:
            raise Exception(  # todo: fix this
                "A task must be connected to its source before it can be subscribed."
            )

        task_observer: TaskObserver[U, E] = args.p_task_observers[self.id]
        shared = task_observer.shared

        shared.downstream[self.id] = observer

        trampoline = init_trampoline(error_logger=state.p_error_logger)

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
                                return state.p_contcert_logger.error(
                                    msg=exc.format(),
                                    virtual_count=args.p_virtual_count,
                                    async_index=args.p_async_index,
                                )

                    # send value from shared memory
                    case OnSuccessState():
                        return observer.notify(
                            init_on_success(  # pyright: ignore[reportArgumentType]
                                item=shared.value,
                                item_scheduler=state.p_item_scheduler,
                            )
                        )

                    # send exception from shared memory
                    case OnErrorState():
                        return observer.notify(
                            init_on_error(  # pyright: ignore[reportArgumentType]
                                exception=shared.exception,
                                item_scheduler=state.p_item_scheduler,
                            )
                        )

                    case CancelledState():
                        return observer.notify(
                            init_on_success(  # pyright: ignore[reportArgumentType]
                                item=RuntimeError("Task has already been cancelled."),
                                item_scheduler=state.p_item_scheduler,
                            )
                        )

                    case UnexpectedState(msg=msg):
                        return state.p_contcert_logger.error(
                            msg=msg,
                            virtual_count=args.p_virtual_count,
                            async_index=args.p_async_index,
                        )

            match trampoline.run(
                init_task(
                    callable=apply_subscribe_transition,
                    virtual_count=args.p_virtual_count,
                    async_index=args.p_async_index,
                    cancellation=None,
                )
            ):
                case ContCert() as cert:
                    return cert

                case ErrorTrace() as error:
                    return state.p_contcert_logger.error(
                        msg=error.format(),
                        virtual_count=args.p_virtual_count,
                        async_index=args.p_async_index,
                    )

        match state.p_item_scheduler.scheduler.schedule(
            init_task(
                callable=schedule_subscription,
                virtual_count=args.p_virtual_count,
                async_index=args.p_async_index,
                cancellation=None,
            )
        ):
            case ContCert() as cert:
                pass

            case ErrorTrace() as error:
                cert = state.p_contcert_logger.error(
                    msg=error.format(),
                    virtual_count=args.p_virtual_count,
                    async_index=args.p_async_index,
                )

        return state, SubscriptionResult(
            certificate=cert,
            cancellable=TaskSubscriptionCancellable(
                id=self.id,
                shared=shared,
            ),
        )
