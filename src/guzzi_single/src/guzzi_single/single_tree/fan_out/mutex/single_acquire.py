from __future__ import annotations

from dataclasses import dataclass
from typing import override

from guzzi_reactive_primitives.typing import ItemScheduler

from guzzi_contcert.abc import ContCert
from guzzi_contcert.errors import ErrorTrace
from guzzi_scheduler import init_task
from guzzi_scheduler.typing import LoopLikeScheduler, Trampoline
from guzzi_single.single_tree.base_state import BaseState
from guzzi_single.single_tree.fan_out.mutex.mutex import Mutex
from guzzi_single.single_tree.fan_out.mutex.observer import MutexObserver
from guzzi_single.single_tree.fan_out.mutex.state_transitions import acquire_transition
from guzzi_single.single_tree.fan_out.mutex.states import ActiveState, UnexpectedState
from guzzi_single.single_tree.fan_out.mutex.subscribe_args import MutexSubscribeArgs
from guzzi_single.single_tree.node import SingleChildSingleNode, SingleNode
from guzzi_single.single_tree.observer import Observer
from guzzi_single.single_tree.subscription_result import SubscriptionResult


@dataclass(frozen=True)
class AcquireSingleNode[S: BaseState, A: MutexSubscribeArgs, U, E](
    SingleChildSingleNode[S, A, U, U, E, E]
):
    child: SingleNode[S, A, U, E]
    mutex: Mutex

    @override
    def subscribe(
        self,
        state: S,
        observer: Observer[U, E],
        args: A,
    ) -> tuple[S, SubscriptionResult]:

        if self.mutex not in args.p_mutexes:
            state.p_error_logger.error(
                f"Acquire: Mutex {self.mutex} is not registered."
            )
            return self.child.subscribe(state, observer, args)
        shared = args.p_mutexes[self.mutex]

        # obtain id
        with shared.counter_lock:
            id = shared.counter
            shared.counter += 1

        mutex_observer = MutexObserver[U, E](
            id=id,
            upstream=None,
            downstream=observer,
            shared=shared,
        )

        def subscribe(item_scheduler: ItemScheduler): #, LoopLikeScheduler, trampoline: Trampoline):
            _, result = self.child.subscribe(
                state=state.derive_state(
                    item_scheduler=item_scheduler,
                    # trampoline=trampoline,
                ),
                observer=mutex_observer,
                args=args.update_basics(
                    virtual_count=1,
                    async_index=shared.async_index,
                ),
            )
            mutex_observer.upstream = result.cancellable
            return result.certificate

        shared.subscriptions[id] = subscribe

        task = init_task(
            callable=lambda: subscribe(state.p_item_scheduler), #, state.p_trampoline),
            virtual_count=1,
            async_index=shared.async_index,
            cancellation=None,
        )

        with shared.state_lock:
            mutex_state = acquire_transition(shared.state, id=id)
            shared.state = mutex_state

            match mutex_state:
                case ActiveState():
                    if mutex_state.current == id:
                        cert = state.p_item_scheduler.trampoline.schedule(task)
                        match cert:
                            case ErrorTrace() as err:
                                cert = state.p_contcert_logger.error(
                                    msg=err.format(),
                                    virtual_count=1,
                                    async_index=shared.async_index,
                                )

                            case ContCert():
                                pass

                        match shared.async_translation.activate(
                            cert=cert,
                        ):
                            case ErrorTrace() as err:
                                state.p_error_logger.error(err.format())
                            case _:
                                pass

        match mutex_state:
            case ActiveState():
                pass

            case UnexpectedState(msg=msg):
                downstream_cert = state.p_contcert_logger.error(
                    msg=msg,
                    virtual_count=args.p_virtual_count,
                    async_index=args.p_async_index,
                )

        match shared.async_translation.increase(
            virtual_count=args.p_virtual_count,
            async_index=args.p_async_index,
        ):
            case ContCert() as downstream_cert:
                pass

            case ErrorTrace() as err:
                downstream_cert = state.p_contcert_logger.error(
                    msg=err.format(),
                    virtual_count=args.p_virtual_count,
                    async_index=args.p_async_index,
                )

        return state, SubscriptionResult(
            certificate=downstream_cert,
            cancellable=mutex_observer,
        )

    @property
    @override
    def p_child(self) -> SingleNode[S, A, U, E]:
        return self.child


# def init_mutex_node[S: BaseState, A: TaskSubscribeArgs, U, E, TU, TE](
#     child: SingleNode[S, A, U, E],
#     task: Task[S, A, TU, TE],
# ):
#     return ConnectSingleNode(
#         child=child,
#         source=source,
#         task=task,
#     )
