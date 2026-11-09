from __future__ import annotations

from dataclasses import dataclass
from typing import Never, override

from guzzi_flowable.flowable_tree.fan_in.merge.state_machine import request_transition
from guzzi_flowable.flowable_tree.request_notifications import RequestNotification, init_request_next
from guzzi_flowable.flowable_tree.request_observer import RequestObserver
import guzzi_single as gs
from guzzi_single.typing import (
    Notification,
    Observer as SingleObserver,
    OnError,
    OnSuccess,
)

from guzzi_flowable.flowable_tree.fan_in.merge.state_machine import (
    ActiveState,
    UnexpectedState,
    StopContinuationState,
)
from guzzi_flowable.flowable_tree.notifications import (
    init_on_completed,
    init_on_next,
    init_on_next_and_complete,
)
from guzzi_flowable.flowable_tree.fan_in.merge.shared_memory import (
    MergeSharedMemory,
    OnCompletedMergeNotification,
    OnNextAndCompleteMergeNotification,
    OnNextMergeNotification,
)


@dataclass
class MergeRequestObserver[U, E](RequestObserver):
    shared: MergeSharedMemory[U, E]

    @override
    def notify(
        self,
        notification: RequestNotification,
    ) -> ContCert:

        with self.shared.state_lock:
            n_state = request_transition(
                state=self.shared.state
            )
            self.shared.state = n_state

        match n_state:
            case ActiveState(
                received_ids=received_ids,
            ):
                # Empty received notifications queue
                if not received_ids:
                    match n := self.shared.notifications.pop():
                        case OnNextMergeNotification():
                            cert = n.observer.notify(
                                init_request_next(
                                    item_scheduler=notification.p_item_scheduler,
                                )
                            )
                            return cert

                        case _:
                            with self.shared.certs_lock:
                                cert = self.shared.certs.pop()
                            return cert

                else:
                    match n := self.shared.notifications.pop():
                        case OnNextMergeNotification(item=next_item):
                            cert = n.observer.notify(
                                init_request_next(
                                    item_scheduler=notification.p_item_scheduler,
                                )
                            )
                            with self.shared.certs_lock:
                                self.shared.certs.append(cert)

                            cert = self.shared.downstream.notify(
                                init_on_next(
                                    item=next_item,
                                    item_scheduler=notification.p_item_scheduler,
                                    observer=MergeRequestObserver(
                                        shared=self.shared,
                                    ),
                                )
                            )
                            return cert

                        case OnNextAndCompleteMergeNotification(item=next_item):
                            cert = self.shared.downstream.notify(
                                init_on_next_and_complete(
                                    item=next_item,
                                    item_scheduler=notification.p_item_scheduler,
                                )
                            )
                            return cert

                        case OnCompletedMergeNotification():
                            cert = self.shared.downstream.notify(
                                init_on_completed(
                                    item_scheduler=notification.p_item_scheduler,
                                )
                            )
                            return cert

                        case _:
                            raise Exception()

            case StopContinuationState(index=index):
                return self.shared.certs[index]

            case UnexpectedState(msg=msg):
                raise Exception(msg)

