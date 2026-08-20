from __future__ import annotations

from dataclasses import dataclass
from typing import Never, override

import guzzi_single as gs
from guzzi_single.typing import (
    Notification,
    Observer as SingleObserver,
    OnError,
    OnSuccess,
)

from guzzi_flowable.flowable_tree.fan_in.merge.states import (
    ActiveState,
    ErrorState,
    StopContinuationState,
)
from guzzi_flowable.flowable_tree.fan_in.merge.state_transitions import (
    RequestTransition,
    ToStateTransition,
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
class MergeRequestObserver[U, E](SingleObserver[None, Never]):
    shared: MergeSharedMemory[U, E]

    @override
    def notify(
        self,
        notification: Notification[None, Never],
    ) -> ContCert:
        match notification:
            case OnSuccess():
                transition = RequestTransition(
                    child=None,  # pyright: ignore[reportArgumentType]
                )

                with self.shared.transition_lock:
                    transition.child = self.shared.transition
                    n_state = transition.get_state()
                    self.shared.transition = ToStateTransition(state=n_state)

                match n_state:
                    case ActiveState(
                        received_ids=received_ids,
                    ):
                        # Empty received notifications queue
                        if not received_ids:
                            match n := self.shared.notifications.pop():
                                case OnNextMergeNotification():
                                    cert = n.observer.notify(
                                        gs.init_on_success(
                                            item=None,
                                            trampoline=notification.p_trampoline,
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
                                        gs.init_on_success(
                                            item=None,
                                            trampoline=notification.p_trampoline,
                                            item_scheduler=notification.p_item_scheduler,
                                        )
                                    )
                                    with self.shared.certs_lock:
                                        self.shared.certs.append(cert)

                                    cert = self.shared.downstream.notify(
                                        init_on_next(
                                            item=next_item,
                                            trampoline=notification.p_trampoline,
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
                                            trampoline=notification.p_trampoline,
                                            item_scheduler=notification.p_item_scheduler,
                                        )
                                    )
                                    return cert

                                case OnCompletedMergeNotification():
                                    cert = self.shared.downstream.notify(
                                        init_on_completed(
                                            trampoline=notification.p_trampoline,
                                            item_scheduler=notification.p_item_scheduler,
                                        )
                                    )
                                    return cert

                                case _:
                                    raise Exception()

                    case StopContinuationState(index=index):
                        return self.shared.certs[index]

                    case ErrorState(msg=msg):
                        raise Exception(msg)

            case OnError():
                pass
