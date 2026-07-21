from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from typing import Never, override

from guzzi_contcert.typing import ContCert
import guzzi_single as gs
from guzzi_single.typing import (
    Notification as SingleNotification,
    Observer as SingleObserver,
    OnSuccess as SingleOnSuccess,
    OnError as SingleOnError,
)

from guzzi_flowable.flowable_tree.fan_in.zip.states import (
    ActiveState,
    CompletedState,
    ErrorState,
)
from guzzi_flowable.flowable_tree.fan_in.zip.state_transitions import (
    RequestTransition,
    ToStateTransition,
)
from guzzi_flowable.flowable_tree.fan_in.zip.shared_memory import ZipSharedMemory


@dataclass
class ZipRequestObserver[U, A, E](SingleObserver[None, Never]):
    shared: ZipSharedMemory[U, A, E]
    requested_ids: set[int]

    @override
    def notify(
        self,
        notification: SingleNotification[None, Never],
    ) -> ContCert:
        match notification:
            case SingleOnSuccess():
                transition = RequestTransition(
                    requested_ids=self.requested_ids,
                    child=None,  # pyright: ignore[reportArgumentType]
                )

                with self.shared.transition_lock:
                    transition.child = self.shared.transition
                    n_state = transition.get_state()
                    self.shared.transition = ToStateTransition(
                        state=n_state
                    )

                match n_state:
                    case ActiveState():
                        pass

                    case CompletedState():
                        # todo: assure a single certificate
                        return self.shared.certs[-1]

                    case ErrorState(msg=msg):
                        raise Exception(msg)

                n_upstream: deque[tuple[int, SingleObserver[None, Never]]] = deque()
                certs: list[ContCert] = []
                for id, observer in self.shared.upstream:
                    if id in self.requested_ids:
                        cert = observer.notify(
                            gs.init_on_success(
                                item=None,
                                trampoline=notification.p_trampoline,
                                item_scheduler=notification.p_item_scheduler,
                            )
                        )
                        certs.append(cert)

                    else:
                        n_upstream.append((id, observer))

                self.shared.items = deque()
                self.shared.upstream = n_upstream
                self.shared.certs = certs[1:]

                return certs[0]

            case SingleOnError():
                # todo: handle error
                pass
