from __future__ import annotations

from dataclasses import dataclass
from typing import override

from guzzi_contcert.typing import ContCert

from guzzi_flowable.flowable_tree.fan_in.zip.state_machine import (
    ActiveState,
    CompletedState,
    StopContinuationState,
    UnexpectedState,
    on_completed_transition,
    on_error_transition,
    on_next_transition,
    on_next_and_complete_transition,
)
from guzzi_flowable.flowable_tree.notifications import (
    Notification,
    OnNext,
    OnNextAndComplete,
    OnCompleted,
    OnError,
    init_on_next,
    init_on_next_and_complete,
    init_on_completed,
    init_on_error,
)
from guzzi_flowable.flowable_tree.observer import Observer
from guzzi_flowable.flowable_tree.fan_in.zip.shared_memory import ZipSharedMemory
from guzzi_flowable.flowable_tree.fan_in.zip.request_observer import ZipRequestObserver


@dataclass
class ZipObserver[U, A, E](Observer[U, E]):
    shared: ZipSharedMemory[U, A, E]
    id: int

    @override
    def notify(
        self,
        notification: Notification[U, E],
    ) -> ContCert:
        match notification:
            case OnNext():
                self.shared.items.append((self.id, notification.p_item))
                self.shared.upstream.append((self.id, notification.p_observer))

                with self.shared.state_lock:
                    n_state = on_next_transition(state=self.shared.state, id=self.id)
                    self.shared.state = n_state

                match n_state:
                    # wait for other upstream items
                    case ActiveState(
                        requested_ids=requested_ids,
                        completed_ids=completed_ids,
                    ):
                        if requested_ids:
                            with self.shared.certs_lock:
                                cert = self.shared.certs.pop()
                            return cert

                        else:
                            items = dict(self.shared.items)

                            # backpressure selected upstream flowables
                            self.shared.acc, n_requested_ids = self.shared.zip_func(
                                items,
                                self.shared.acc,
                            )

                            complete_downstream = completed_ids & requested_ids

                            if complete_downstream:
                                with self.shared.state_lock:
                                    n_state = on_completed_transition(
                                        state=self.shared.state, id=self.id
                                    )
                                    self.shared.state = n_state

                                match n_state:
                                    case StopContinuationState(index=index):
                                        return self.shared.certs[index]

                                    case CompletedState():
                                        cert = self.shared.downstream.notify(
                                            init_on_next_and_complete(
                                                item=self.shared.acc,
                                                item_scheduler=notification.p_item_scheduler,
                                            )
                                        )
                                        return cert

                                    case UnexpectedState(msg):
                                        raise Exception(msg)

                            else:
                                cert = self.shared.downstream.notify(
                                    init_on_next(
                                        item=self.shared.acc,
                                        item_scheduler=notification.p_item_scheduler,
                                        observer=ZipRequestObserver(
                                            shared=self.shared,
                                            requested_ids=n_requested_ids,
                                        ),
                                    )
                                )
                                return cert

                    case StopContinuationState(index=index):
                        cert = self.shared.certs[index]
                        return cert

                    case UnexpectedState(msg):
                        raise Exception(msg)

            case OnNextAndComplete():
                self.shared.items.append((self.id, notification.p_item))

                with self.shared.state_lock:
                    n_state = on_next_and_complete_transition(
                        state=self.shared.state, id=self.id
                    )
                    self.shared.state = n_state

                match n_state:
                    # wait for other upstream items
                    case ActiveState(
                        requested_ids=requested_ids,
                        completed_ids=completed_ids,
                    ):
                        if requested_ids:
                            with self.shared.certs_lock:
                                cert = self.shared.certs.pop()
                            return cert

                        else:
                            items = dict(self.shared.items)

                            # backpressure selected upstream flowables
                            self.shared.acc, n_requested_ids = self.shared.zip_func(
                                items,
                                self.shared.acc,
                            )

                            complete_downstream = completed_ids & n_requested_ids

                            if complete_downstream:
                                with self.shared.state_lock:
                                    n_state = on_completed_transition(
                                        state=self.shared.state, id=self.id
                                    )
                                    self.shared.state = n_state

                                match n_state:
                                    case StopContinuationState(index=index):
                                        return self.shared.certs[index]

                                    case CompletedState():
                                        cert = self.shared.downstream.notify(
                                            init_on_next_and_complete(
                                                item=self.shared.acc,
                                                item_scheduler=notification.p_item_scheduler,
                                            )
                                        )
                                        return cert

                                    case UnexpectedState(msg):
                                        raise Exception(msg)

                            else:
                                cert = self.shared.downstream.notify(
                                    init_on_next(
                                        item=self.shared.acc,
                                        item_scheduler=notification.p_item_scheduler,
                                        observer=ZipRequestObserver(
                                            shared=self.shared,
                                            requested_ids=n_requested_ids,
                                        ),
                                    )
                                )
                                return cert

                    case StopContinuationState(index=index):
                        cert = self.shared.certs[index]
                        return cert

                    case UnexpectedState(msg):
                        raise Exception(msg)

            case OnCompleted():
                with self.shared.state_lock:
                    n_state = on_completed_transition(
                        state=self.shared.state, id=self.id
                    )
                    self.shared.state = n_state

                match n_state:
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
