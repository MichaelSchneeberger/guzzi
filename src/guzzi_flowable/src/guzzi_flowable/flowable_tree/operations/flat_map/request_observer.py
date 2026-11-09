from __future__ import annotations

from dataclasses import dataclass
from typing import override


from guzzi_flowable.flowable_tree.operations.flat_map.shared_memory import FlatMapSharedMemory
from guzzi_flowable.flowable_tree.operations.flat_map.state_machine import RequestState, UnexpectedState, request_transition
from guzzi_flowable.flowable_tree.request_notifications import RequestNotification, init_request_next
from guzzi_flowable.flowable_tree.request_observer import RequestObserver
from guzzi_flowable.flowable_tree.operations.flat_map.state_machine import (
    CompletedState,
)
from guzzi_flowable.flowable_tree.notifications import (
    OnCompleted,
    OnNext,
    OnNextAndComplete,
    init_on_completed,
    init_on_next,
    init_on_next_and_complete,
)


@dataclass
class FlatMapRequestObserver[U, E](RequestObserver):
    shared: FlatMapSharedMemory[U, E]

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
            case RequestState(
                received_ids=received_ids,
            ):
                upstream_notification = self.shared.notifications[n_state.id]
                del self.shared.notifications[n_state.id]

                # No more received notifications
                if not received_ids:

                    match upstream_notification:
                        case OnNext():
                            cert = upstream_notification.p_observer.notify(
                                init_request_next(
                                    item_scheduler=notification.p_item_scheduler,
                                )
                            )
                            return cert

                        case _:
                            return self.shared.certs.pop()

                else:
                    match upstream_notification:
                        case OnNext():
                            cert = upstream_notification.p_observer.notify(
                                init_request_next(
                                    item_scheduler=notification.p_item_scheduler,
                                )
                            )
                            self.shared.certs.append(cert)

                            cert = self.shared.downstream.notify(
                                init_on_next(
                                    item=upstream_notification.p_item,
                                    item_scheduler=notification.p_item_scheduler,
                                    observer=self,
                                )
                            )
                            return cert

                        case OnNextAndComplete():
                            cert = self.shared.downstream.notify(
                                init_on_next_and_complete(
                                    item=upstream_notification.p_item,
                                    item_scheduler=notification.p_item_scheduler,
                                )
                            )
                            return cert

                        case OnCompleted():
                            cert = self.shared.downstream.notify(
                                init_on_completed(
                                    item_scheduler=notification.p_item_scheduler,
                                )
                            )
                            return cert

                        case _:
                            raise Exception()

            case CompletedState(index=index):
                return self.shared.certs[index]

            case UnexpectedState(msg=msg):
                raise Exception(msg)

