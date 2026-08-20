from dataclasses import dataclass
import traceback
from typing import Callable, override

from guzzi_contcert.typing import ContCert
from guzzi_flowable.flowable_tree.operations.flat_map.state_transitions import subscribe_transition
from guzzi_flowable.flowable_tree.operations.flat_map.states import ActiveState, ErrorState
import guzzi_scheduler
from guzzi_scheduler.typing import Trampoline
from guzzi_single.typing import Observer as SingleObserver

from guzzi_flowable.flowable_tree.base_state import BaseState
from guzzi_flowable.flowable_tree.base_subscribe_args import BaseSubscribeArgs
from guzzi_flowable.flowable_tree.node import FlowableNode
from guzzi_flowable.flowable_tree.observer import Observer
from guzzi_flowable.flowable_tree.notifications import (
    Notification,
    OnNext,
    OnNextAndComplete,
    init_on_error,
)
from guzzi_flowable.flowable_tree.operations.flat_map.shared_memory import (
    FlatMapSharedMemory,
)


type Err[E] = E | Exception


@dataclass
class FlatMapObserver[S: BaseState, A: BaseSubscribeArgs, U, V, E1, E2](
    Observer[U, E1]
):
    # observer: Observer[V, Err[E1 | E2]]
    shared: FlatMapSharedMemory[U, Err[E1 | E2]]
    func: Callable[[U], FlowableNode[S, A, V, E1 | E2]]
    subscription_state: S
    args: A
    # lock: Lock
    # last_id: int
    # virtual_count: int
    # scheduler: Scheduler
    # func: Callable[[U], FlowableNode[V]]
    # stack: tuple[FrameSummary, ...]
    # raise_immediately: bool

    @override
    def notify(
        self,
        notification: Notification[U, E1],
    ) -> ContCert:

        match notification:
            case OnNext() | OnNextAndComplete():

                match notification:
                    case OnNext():
                        is_outer_completed = False
                    case _:
                        is_outer_completed = True

                with self.shared.state_lock:
                    n_subscription_state = subscribe_transition(
                        state=self.shared.state,
                        is_outer_completed=is_outer_completed,
                    )
                    self.shared.state = n_subscription_state

                match n_subscription_state:
                    case ActiveState():
                        try:
                            inner = self.func(notification.p_item)

                        except Exception as exception:
                            tb = format_lambda_trace(
                                lambda_stack=self.args.p_lambda_stack, exception=exception
                            )
                            self.subscription_state.p_error_logger.error(tb)

                            n_notification = init_on_error(
                                exception=exception,
                                trampoline=notification.p_trampoline,
                                item_scheduler=notification.p_item_scheduler,
                            )
                            return self.shared.downstream.notify(n_notification)

                        n_subscription_state = self.subscription_state.update_item_scheduler(
                            scheduler=notification.p_item_scheduler,
                        )

                        # subscribe inner continuation monad
                        try:
                            n_subscription_state = inner.discover(n_subscription_state)

                            n_subscription_state = inner.assign_virtual_count(
                                state=n_subscription_state,
                                virtual_count=self.args.p_virtual_count,
                                async_index=self.args.p_async_index,
                            )

                            n_subscription_state, result = inner.unsafe_subscribe(
                                state=n_subscription_state,
                                observer=self.shared.downstream,
                                args=self.args,
                            )

                            # todo: what about result.cancellable

                            return result.certificate

                        except Exception as exception:
                            tb = format_lambda_trace(
                                lambda_stack=self.args.p_lambda_stack, exception=exception
                            )
                            self.subscription_state.p_error_logger.error(tb)

                            n_notification = init_on_error(
                                exception=exception,
                                trampoline=notification.p_trampoline,
                                item_scheduler=notification.p_item_scheduler,
                            )
                            return self.shared.downstream.notify(n_notification)

                    case ErrorState():
                        pass

    #             # trampoline = guzzi_scheduler.init_trampoline(
    #             #     lambda_trace_logger=self.state.p_lambda_trace_logger,
    #             # )
    #
    #             # with self.lock:
    #             #     id = self.last_id
    #             #     self.last_id += 1
    #
    #             state = init_state(
    #                 subscription_trampoline=trampoline,
    #             )
    #
    #             sink = FlatMapInnerObserver(
    #                 id=id,
    #                 shared=self.shared,
    #             )
    #
    #     try:
    #         state, result = subscribe_single_sink(
    #             source=flowable,
    #             args=init_subscribe_args(
    #                 observer=sink,
    #                 virtual_count=self.virtual_count,
    #                 scheduler=self.scheduler,
    #             ),
    #             state=state,
    #         )
    #
    #     except SingleOperatorException as exception:
    #         if self.raise_immediately:
    #             raise
    #
    #         exception = RxBpException(
    #             "\n".join(
    #                 (
    #                     exception.args[0],
    #                     to_execution_exception_message(traceback.format_exc()),
    #                 )
    #             )
    #         )
    #         return self.shared.downstream.on_error(exception)
    #
    #     except Exception:
    #         if self.raise_immediately:
    #             raise RxBpException(to_operator_exception_message(stack=self.stack))
    #
    #         exception = RxBpException(
    #             "\n".join(
    #                 (
    #                     to_execution_exception_message(traceback.format_exc()),
    #                     to_operator_exception_message(stack=self.stack),
    #                 )
    #             )
    #         )
    #         return self.shared.downstream.on_error(exception)
    #
    #     self.shared.cancellables[id] = result.cancellable
    #
    #     if handler is None:
    #         transition = OnNextAndCompleteOuterTransition(
    #             id=id,
    #             child=None,  # type: ignore
    #             certificate=result.certificate,
    #         )
    #
    #     else:
    #         transition = OnNextOuterTransition(
    #             id=id,
    #             child=None,  # type: ignore
    #             certificate=result.certificate,
    #         )
    #
    #     with self.shared.lock:
    #         transition.child = self.shared.transition
    #         self.shared.transition = transition
    #
    #     match state := transition.get_state():
    #         case StopContinuationStateMixin(certificate=certificate):
    #             return gs.from_(certificate)
    #
    #         case ActiveStateMixin():
    #             if handler is None:
    #                 raise Exception(f"Unexpected state {state}.")
    #
    #             else:
    #                 certificate = handler.resume(
    #                     trampoline, handler.virtual_count, None
    #                 )
    #                 return gs.from_(certificate)
    #
    #         case TerminatedStateMixin(outer_certificate=outer_certificate):
    #             return gs.from_(outer_certificate)
    #
    #         case _:
    #             raise Exception(f"Unexpected state {state}.")
    #
    # def on_next(self, trampoline: Trampoline, item: U, observer: SingleObserver[None]):
    #     # print(f"on_next({item})")
    #
    #     def on_next_subscription(_, handler: DeferredHandler):
    #         return self._on_next(item, handler)
    #
    #     return gs.defer(on_next_subscription)
    #
    # def on_next_and_complete(self, item: U):
    #     # print(f"on_next_and_completed({item})")
    #     return self._on_next(item, None)
    #
    # def on_completed(self):
    #     transition = OnCompletedOuterTransition(
    #         child=None,  # type: ignore
    #     )
    #
    #     with self.shared.lock:
    #         transition.child = self.shared.transition
    #         self.shared.transition = transition
    #
    #     match state := transition.get_state():
    #         case OnCompletedState():
    #             return self.shared.downstream.on_completed()
    #
    #         case StopContinuationStateMixin(certificate=certificate):
    #             return gs.from_(certificate)
    #
    #         case _:
    #             raise Exception(f"Unexpected state {state}.")
    #
    # def on_error(self, exception: Exception):
    #     transition = OnErrorOuterTransition(
    #         child=None,  # type: ignore
    #         exception=exception,
    #     )
    #
    #     with self.shared.lock:
    #         transition.child = self.shared.transition
    #         self.shared.transition = transition
    #
    #     match state := transition.get_state():
    #         case OnErrorState(
    #             exception=exception,
    #             certificates=certificates,
    #         ):
    #             for id, certificate in certificates.items():
    #                 self.shared.cancellables[id].cancel(certificate)
    #
    #             return self.shared.downstream.on_error(exception)
    #
    #         case HasTerminatedState(certificate=certificate):
    #             return gs.from_(certificate)
    #
    #         case _:
    #             raise Exception(f"Unexpected state {state}.")
