from __future__ import annotations

from dataclasses import dataclass
from typing import Never, override

import guzzi_contcert
from guzzi_contcert.typing import ContCert
import guzzi_scheduler

from guzzi_single.typing import (
    Notification as SingleNotification,
    Observer as SingleObserver,
    OnSuccess as SingleOnSuccess,
    OnError as SingleOnError,
)
import guzzi_single as gs

from guzzi_flowable.flowable_tree.observer import Observer
from guzzi_flowable.flowable_tree.fan_out.share.states import ActiveState, ErrorState
from guzzi_flowable.flowable_tree.fan_out.share.state_transitions import (
    RequestTransition,
    ToStateTransition,
)
from guzzi_flowable.flowable_tree.fan_out.share.shared_memory import ShareSharedMemory


@dataclass
class ShareRequestObserver[U, E](SingleObserver[None, Never]):
    id: int
    downstream: Observer[U, E]
    shared: ShareSharedMemory[U, E]

    @override
    def notify(
        self,
        notification: SingleNotification[None, Never],
    ) -> ContCert:
        match notification:
            case SingleOnSuccess():
                transition = RequestTransition(
                    child=None,  # pyright: ignore[reportArgumentType]
                    id=self.id,
                )

                with self.shared.transition_lock:
                    transition.child = self.shared.transition
                    n_state = transition.get_state()
                    self.shared.transition = ToStateTransition(state=n_state)

                    match n_state:
                        case ActiveState(
                            buffer_map=buffer_map,
                        ):
                            index = buffer_map.mapping[self.id]

                            # await next upstream item
                            if index == buffer_map.next_index :
                                n_observers = sum(
                                    1
                                    for idx in buffer_map.mapping.values()
                                    if idx == (buffer_map.next_index)
                                )

                                # request next item from upstream
                                if n_observers == 1:

                                    def request_next(self=self) -> ContCert:
                                        cert = self.shared.upstream.notify(
                                            gs.init_on_success(
                                                item=None,
                                                trampoline=notification.p_trampoline,
                                                item_scheduler=notification.p_item_scheduler,
                                            )
                                        )
                                        return cert

                                    cert = notification.p_trampoline.schedule(
                                        guzzi_scheduler.init_task(
                                            callable=request_next,
                                            virtual_count=self.shared.virtual_count,
                                            async_index=self.shared.async_index,
                                            cancellation=None,
                                        ),
                                    )
                                    # print(cert)

                                    with self.shared.cert_lock:
                                        self.shared.cert = cert

                match n_state:
                    case ActiveState():
                        with self.shared.cert_lock:
                            cert, self.shared.cert = guzzi_contcert.take(
                                cert=self.shared.cert,
                                virtual_count=self.shared.virtual_count_partition[self.id],
                                lambda_trace_logger=self.shared.lambda_trace_logger,
                            )

                        return cert

                    case ErrorState(msg=msg):
                        raise Exception(msg)

            case SingleOnError():
                # todo: handle error
                raise NotImplementedError
