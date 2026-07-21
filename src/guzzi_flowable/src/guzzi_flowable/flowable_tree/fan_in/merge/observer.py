from __future__ import annotations

from dataclasses import dataclass
from typing import override

from guzzi_contcert.typing import ContCert

from guzzi_flowable.flowable_tree.notifications import Notification, OnCompleted, OnError, OnNext, OnNextAndComplete, init_on_completed, init_on_error, init_on_next, init_on_next_and_complete
from guzzi_flowable.flowable_tree.fan_in.merge.request_observer import MergeRequestObserver
from guzzi_flowable.flowable_tree.fan_in.merge.states import (
    ActiveState,
    CompletedState,
    ErrorState,
    StopContinuationState,
)
from guzzi_flowable.flowable_tree.fan_in.merge.state_transitions import (
    OnCompletedTransition,
    OnErrorTransition,
    OnNextTransition,
    OnNextAndCompleteTransition,
)
from guzzi_flowable.flowable_tree.fan_in.merge.shared_memory import MergeSharedMemory, OnCompletedMergeNotification, OnNextMergeNotification, OnNextAndCompleteMergeNotification
from guzzi_flowable.flowable_tree.observer import Observer


@dataclass
class MergeObserver[U, E](Observer[U, E]):
    shared: MergeSharedMemory[U, E]
    id: int

    @override
    def notify(
        self,
        notification: Notification[U, E],
    ) -> ContCert:
        match notification:
            case OnNext():
                # print(f"on_next({item})")
                self.shared.notifications.append(
                    OnNextMergeNotification(
                        item=notification.p_item,
                        observer=notification.p_observer,
                    )
                )

                transition = OnNextTransition(
                    id=self.id,
                    child=None,  # type: ignore  # pyright: ignore[reportArgumentType]
                )

                with self.shared.transition_lock:
                    transition.child = self.shared.transition
                    self.shared.transition = transition

                match transition.get_state():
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
                                    observer=MergeRequestObserver(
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
                self.shared.notifications.append(
                    OnNextAndCompleteMergeNotification(
                        item=notification.p_item,
                    )
                )

                transition = OnNextAndCompleteTransition(
                    id=self.id,
                    child=None,  # type: ignore  # pyright: ignore[reportArgumentType]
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

