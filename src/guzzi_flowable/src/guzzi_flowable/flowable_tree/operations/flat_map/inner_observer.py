from __future__ import annotations

from dataclasses import dataclass
from typing import override

from guzzi_contcert.typing import ContCert
from guzzi_flowable.flowable_tree.notifications import Notification, OnNext, OnNextAndComplete, init_on_next
from guzzi_flowable.flowable_tree.observer import Observer
from guzzi_flowable.flowable_tree.operations.flat_map.shared_memory import FlatMapSharedMemory
from guzzi_flowable.flowable_tree.operations.flat_map.state_transitions import OnNextAndCompleteTransition, OnNextTransition
from guzzi_flowable.flowable_tree.operations.flat_map.states import ActiveState, ErrorState, StopContinuationState


@dataclass
class FlatMapInnerObserver[U, E](Observer[U, E]):
    shared: FlatMapSharedMemory[U, E]
    id: int

    @override
    def notify(
        self,
        notification: Notification[U, E],
    ) -> ContCert:
        match notification:
            case OnNext():
                # print(f"on_next({item})")
                self.shared.notifications.append(notification)

                transition = OnNextTransition(
                    id=self.id,
                )

                with self.shared.state_lock:
                    state = transition.get_state(self.shared.state)
                    self.shared.state = state

                match state:
                    case ActiveState(
                        received_ids=received_ids,
                    ):
                        # Merge observable is idle; send item downstream
                        if len(received_ids) == 1:
                            cert = self.shared.downstream.notify(
                                init_on_next(
                                    item=notification.p_item,
                                    trampoline=notification.p_trampoline,
                                    item_scheduler=notification.p_item_scheduler,
                                    observer=FlatMapRequestObserver(
                                        shared=self.shared,
                                    ),
                                )
                            )
                            return cert

                        else:
                            # since the first 
                            with self.shared.certs_lock:
                                cert = self.shared.certs.pop()
                            return cert

                    case StopContinuationState(index=index):
                        cert = self.shared.certs[index]
                        return cert

                    case ErrorState(msg):
                        raise Exception(msg)

            case OnNextAndComplete():
                # print(f"on_next_and_complete({item})")
                self.shared.notifications.append(notification)

                transition = OnNextAndCompleteTransition(
                    id=self.id,
                )

                with self.shared.transition_lock:
                    transition.child = self.shared.transition
                    self.shared.transition = transition

                match transition.get_state():
                    case ActiveState(
                        received_ids=received_ids,
                    ):
                        if len(received_ids) == 1:
                            # _ = self.shared.items.pop()
                            cert = self.shared.downstream.notify(
                                init_on_next(
                                    item=notification.p_item,
                                    trampoline=notification.p_trampoline,
                                    item_scheduler=notification.p_item_scheduler,
                                    observer=MergeRequestObserver(
                                        shared=self.shared,
                                    ),
                                )
                            )
                            return cert

                        else:
                            with self.shared.certs_lock:
                                cert = self.shared.certs.pop()
                            return cert

                    case StopContinuationState(index=index):
                        cert = self.shared.certs[index]
                        return cert

                    case CompletedState():
                        cert = self.shared.downstream.notify(
                            init_on_next_and_complete(
                                item=notification.p_item,
                                trampoline=notification.p_trampoline,
                                item_scheduler=notification.p_item_scheduler,
                            )
                        )
                        return cert

                    case ErrorState(msg):
                        raise Exception(msg)

            case OnCompleted():
                self.shared.notifications.append(OnCompletedMergeNotification())

                transition = OnCompletedTransition(
                    child=None,  # pyright: ignore[reportArgumentType]
                    id=self.id,
                )

                with self.shared.transition_lock:
                    transition.child = self.shared.transition
                    self.shared.transition = transition

                match transition.get_state():
                    case ActiveState():
                        with self.shared.certs_lock:
                            cert = self.shared.certs.pop()
                        return cert

                    case StopContinuationState(index=index):
                        return self.shared.certs[index]

                    case CompletedState():
                        return self.shared.downstream.notify(
                            init_on_completed(
                                trampoline=notification.p_trampoline,
                                item_scheduler=notification.p_item_scheduler,
                            )
                        )

                    case ErrorState(msg):
                        raise Exception(msg)

            case OnError():
                transition = OnErrorTransition(
                    child=None,  # pyright: ignore[reportArgumentType]
                    id=self.id,
                )

                with self.shared.transition_lock:
                    transition.child = self.shared.transition
                    self.shared.transition = transition

                match transition.get_state():
                    case StopContinuationState(index=index):
                        return self.shared.certs[index]

                    case CompletedState():
                        return self.shared.downstream.notify(
                            init_on_error(
                                exception=notification.p_exception,
                                trampoline=notification.p_trampoline,
                                item_scheduler=notification.p_item_scheduler,
                            )
                        )

                    case ErrorState(msg):
                        raise Exception(msg)


    # def _on_next(self, state: FlatMapState):
    #     match state:
    #         case OnNextState(
    #             value=value,
    #             observer=observer,
    #         ):
    #             _ = yield from self.shared.downstream.on_next(value)
    #
    #             if observer is None:
    #                 certificate = None
    #
    #             else:
    #                 certificate, *_ = yield from guzzi_single.from_(None).connect(
    #                     (observer,)
    #                 )
    #
    #             transition = RequestTransition(
    #                 child=None,  # type: ignore
    #                 id=self.id,
    #                 certificate=certificate,
    #             )
    #
    #             with self.shared.lock:
    #                 transition.child = self.shared.transition
    #                 state = transition.get_state()
    #                 self.shared.transition = ToStateTransition(state=state)
    #
    #             match state:
    #                 case CancelledStopRequestState(
    #                     certificates=certificates, 
    #                     certificate=certificate,
    #                 ):
    #                     self.shared.cancellables[self.id].cancel(certificates[self.id])
    #
    #                     return gs.from_(certificate)
    #
    #                 case _:
    #                     pass
    #
    #             # help pyright to infer correct type
    #             continuation: Single[ContCert] = self._on_next(state)
    #
    #             return continuation
    #
    #         case KeepWaitingState(certificate=certificate):
    #             return gs.from_(certificate)
    #
    #         case AwaitOnNextState(certificate=certificate):
    #             return gs.from_(certificate)
    #
    #         case OnNextAndCompleteState(value=value):
    #             return self.shared.downstream.on_next_and_complete(value)
    #
    #         case HasTerminatedState(certificate=certificate):
    #             return gs.from_(certificate)
    #
    #         case _:
    #             raise Exception(f"Unexpected state {state}.")
    #
    # @do()
    # def on_next(self, value: V):
    #     # print(f'on_next({value}), id={self.id}')
    #
    #     # wait for upstream observer before continuing to simplify concurrency
    #     def on_next_subscription(_: Trampoline, handler: DeferredHandler):
    #         transition = OnNextTransition(
    #             child=None,  # type: ignore
    #             id=self.id,
    #             value=value,
    #             observer=handler,
    #         )
    #
    #         with self.shared.lock:
    #             transition.child = self.shared.transition
    #             self.shared.transition = transition
    #
    #         state = transition.get_state()
    #         certificate = self._on_next(state)
    #         return certificate
    #
    #     return gs.defer(on_next_subscription)
    #
    # @do()
    # def on_next_and_complete(self, value: V):
    #     # print(f'on_next_and_complete({value}), id={self.id}')
    #
    #     transition = OnNextAndCompleteTransition(
    #         child=None,  # type: ignore
    #         id=self.id,
    #         value=value,
    #     )
    #
    #     with self.shared.lock:
    #         transition.child = self.shared.transition
    #         self.shared.transition = transition
    #
    #     state = transition.get_state()
    #     return self._on_next(state)
    #
    # def on_completed(self):
    #     transition = OnCompletedTransition(
    #         child=None,  # type: ignore
    #         id=self.id,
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
    #     # print(f'on_error({exception}), id={self.id}')
    #
    #     transition = OnErrorTransition(
    #         id=self.id,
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
    #             outer_certificate=outer_certificate,
    #         ):
    #             for id, certificate in certificates.items():
    #                 self.shared.cancellables[id].cancel(certificate)
    #
    #             self.shared.upstream_cancellable.cancel(outer_certificate)
    #
    #             return self.shared.downstream.on_error(exception)
    #
    #         case HasTerminatedState(certificate=certificate):
    #             return gs.from_(certificate)
    #
    #         case _:
    #             raise Exception(f"Unexpected state {state}.")
