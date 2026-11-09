from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from typing import Never, override

from guzzi_contcert.typing import ContCert
from guzzi_flowable.flowable_tree.fan_in.zip.state_machine import (
    ActiveState,
    CompletedState,
    UnexpectedState,
    request_transition,
)
from guzzi_flowable.flowable_tree.request_notifications import RequestNotification
from guzzi_flowable.flowable_tree.request_observer import RequestObserver
import guzzi_single as gs
from guzzi_single.typing import (
    Notification as SingleNotification,
    Observer as SingleObserver,
    OnSuccess as SingleOnSuccess,
    OnError as SingleOnError,
)

from guzzi_flowable.flowable_tree.fan_in.zip.shared_memory import ZipSharedMemory


@dataclass
class ZipRequestObserver[U, A, E](RequestObserver):
    shared: ZipSharedMemory[U, A, E]
    requested_ids: set[int]

    @override
    def notify(
        self,
        notification: RequestNotification,
    ) -> ContCert:

        with self.shared.state_lock:
            n_state = request_transition(
                state=self.shared.state, requested_ids=self.requested_ids
            )
            self.shared.state = n_state

        match n_state:
            case ActiveState():
                pass

            case CompletedState():
                # todo: assure a single certificate
                return self.shared.certs[-1]

            case UnexpectedState(msg=msg):
                raise Exception(msg)

        n_upstream: deque[tuple[int, SingleObserver[None, Never]]] = deque()
        certs: list[ContCert] = []
        for id, observer in self.shared.upstream:
            if id in self.requested_ids:
                cert = observer.notify(
                    gs.init_on_success(
                        item=None,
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
