from __future__ import annotations

from dataclasses import dataclass
from typing import override

from guzzi_contcert.typing import ContCert

from guzzi_flowable.flowable_tree.fan_in.merge.state_machine import on_completed_transition, on_error_transition, on_next_transition
from guzzi_flowable.flowable_tree.fan_out.share.state_machine import on_next_and_complete_transition
from guzzi_flowable.flowable_tree.notifications import Notification, OnCompleted, OnError, OnNext, OnNextAndComplete, init_on_completed, init_on_error, init_on_next, init_on_next_and_complete
from guzzi_flowable.flowable_tree.fan_in.merge.request_observer import MergeRequestObserver
from guzzi_flowable.flowable_tree.fan_in.merge.state_machine import (
    ActiveState,
    CompletedState,
    UnexpectedState,
    StopContinuationState,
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

                with self.shared.state_lock:
                    n_state = on_next_transition(state=self.shared.state, id=self.id)
                    self.shared.state = n_state

                match n_state:
                    case ActiveState(
                        received_ids=received_ids,
                    ):
                        # Merge observable is idle; send item downstream
                        if len(received_ids) == 1:
                            cert = self.shared.downstream.notify(
                                init_on_next(
                                    item=notification.p_item,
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

                    case UnexpectedState(msg):
                        raise Exception(msg)

            case OnNextAndComplete():
                # print(f"on_next_and_complete({item})")
                self.shared.notifications.append(
                    OnNextAndCompleteMergeNotification(
                        item=notification.p_item,
                    )
                )

                with self.shared.state_lock:
                    n_state = on_next_and_complete_transition(
                        state=self.shared.state, id=self.id
                    )
                    self.shared.state = n_state

                match n_state:
                    case ActiveState(
                        received_ids=received_ids,
                    ):
                        if len(received_ids) == 1:
                            # _ = self.shared.items.pop()
                            cert = self.shared.downstream.notify(
                                init_on_next(
                                    item=notification.p_item,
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
                                item_scheduler=notification.p_item_scheduler,
                            )
                        )
                        return cert

                    case UnexpectedState(msg):
                        raise Exception(msg)

            case OnCompleted():
                self.shared.notifications.append(OnCompletedMergeNotification())

                with self.shared.state_lock:
                    n_state = on_completed_transition(
                        state=self.shared.state, id=self.id
                    )
                    self.shared.state = n_state

                match n_state:
                    case ActiveState():
                        with self.shared.certs_lock:
                            cert = self.shared.certs.pop()
                        return cert

                    case StopContinuationState(index=index):
                        return self.shared.certs[index]

                    case CompletedState():
                        return self.shared.downstream.notify(
                            init_on_completed(
                                item_scheduler=notification.p_item_scheduler,
                            )
                        )

                    case UnexpectedState(msg):
                        raise Exception(msg)

            case OnError():
                with self.shared.state_lock:
                    n_state = on_error_transition(state=self.shared.state, id=self.id)
                    self.shared.state = n_state

                match n_state:
                    case StopContinuationState(index=index):
                        return self.shared.certs[index]

                    case CompletedState():
                        return self.shared.downstream.notify(
                            init_on_error(
                                exception=notification.p_exception,
                                item_scheduler=notification.p_item_scheduler,
                            )
                        )

                    case UnexpectedState(msg):
                        raise Exception(msg)

