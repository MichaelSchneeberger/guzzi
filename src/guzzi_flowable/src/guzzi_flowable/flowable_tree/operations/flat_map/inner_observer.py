from __future__ import annotations

from dataclasses import dataclass
from typing import override

from guzzi_contcert.typing import ContCert
from guzzi_flowable.flowable_tree.notifications import (
    Notification,
    OnCompleted,
    OnError,
    OnNext,
    OnNextAndComplete,
    init_on_completed,
    init_on_error,
    init_on_next,
    init_on_next_and_complete,
)
from guzzi_flowable.flowable_tree.observer import Observer
from guzzi_flowable.flowable_tree.operations.flat_map.request_observer import FlatMapRequestObserver
from guzzi_flowable.flowable_tree.operations.flat_map.shared_memory import (
    FlatMapSharedMemory,
)
from guzzi_flowable.flowable_tree.operations.flat_map.state_machine import (
    ActiveState,
    CompletedState,
    UnexpectedState,
    CancelledState,
    on_completed_transition,
    on_error_transition,
    on_next_and_completed_transition,
    on_next_transition,
)


@dataclass
class FlatMapInnerObserver[U, E](Observer[U, E]):
    request_observer: FlatMapRequestObserver[U, E]
    shared: FlatMapSharedMemory[U, E]
    id: int

    @override
    def notify(
        self,
        notification: Notification[U, E],
    ) -> ContCert:

        self.shared.notifications[self.id] = notification

        match notification:
            case OnNext():
                # print(f"inner_on_next({notification.p_item})")

                with self.shared.state_lock:
                    n_state = on_next_transition(state=self.shared.state, id=self.id)
                    self.shared.state = n_state

                match n_state:
                    case ActiveState(
                        received_ids=received_ids,
                    ):
                        # send item downstream
                        if len(received_ids) == 1:
                            return self.shared.downstream.notify(
                                init_on_next(
                                    item=notification.p_item,
                                    item_scheduler=notification.p_item_scheduler,
                                    observer=self.request_observer,
                                )
                            )

                        else:
                            return self.shared.certs.pop()

                    case CancelledState():
                        return self.shared.certs.pop()

                    case UnexpectedState(msg):
                        raise Exception(msg)

            case OnNextAndComplete():
                # print(f"inner_on_next_and_complete({notification.p_item})")

                with self.shared.state_lock:
                    n_state = on_next_and_completed_transition(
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
                                    observer=self.request_observer,
                                )
                            )
                            return cert

                        else:
                            return self.shared.certs.pop()

                    case CancelledState():
                        return self.shared.certs.pop()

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
                # print('inner_on_completed()')

                with self.shared.state_lock:
                    n_state = on_completed_transition(
                        state=self.shared.state, id=self.id
                    )
                    self.shared.state = n_state

                match n_state:
                    case ActiveState():
                        return self.shared.certs.pop()

                    case CancelledState():
                        return self.shared.certs.pop()

                    case CompletedState():
                        return self.shared.downstream.notify(
                            init_on_completed(
                                item_scheduler=notification.p_item_scheduler,
                            )
                        )

                    case UnexpectedState(msg):
                        raise Exception(msg)

            case OnError():
                # print('on_error()')
                with self.shared.state_lock:
                    n_state = on_error_transition(state=self.shared.state, id=self.id)
                    self.shared.state = n_state

                match n_state:
                    case CancelledState():
                        return self.shared.certs.pop()

                    case CompletedState():
                        return self.shared.downstream.notify(
                            init_on_error(
                                exception=notification.p_exception,
                                item_scheduler=notification.p_item_scheduler,
                            )
                        )

                    case UnexpectedState(msg):
                        raise Exception(msg)

