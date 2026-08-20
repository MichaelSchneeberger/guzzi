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

from guzzi_flowable.flowable_tree.notifications import init_on_next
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
    virtual_count: int
    async_index: int
    shared: ShareSharedMemory[U, E]
    notification: SingleNotification[None, Never] | None

    @override
    def notify(
        self,
        notification: SingleNotification[None, Never],
    ) -> ContCert:
        self.notification = notification

        match notification:
            case SingleOnSuccess():
                transition = RequestTransition(
                    child=None,  # pyright: ignore[reportArgumentType]
                    id=self.id,
                )

                # buffer_index = 0

                with self.shared.transition_lock:
                    transition.child = self.shared.transition
                    n_state = transition.get_state()
                    self.shared.transition = ToStateTransition(state=n_state)

                    # the first downstream request must acquire a continuation certificate
                    #   strictly before the next downstream request
                    match n_state:
                        case ActiveState(
                            buffer_map=buffer_map,
                        ):
                            buffer_index = buffer_map.mapping[self.id]

                            # await next upstream item
                            if buffer_index == buffer_map.next_index:
                                n_observers = sum(
                                    1
                                    for idx in buffer_map.mapping.values()
                                    if idx == (buffer_map.next_index)
                                )

                                # request next upstream item upstream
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

                                    # with self.shared.cert_lock:
                                    self.shared.cert = cert

                                cert, self.shared.cert = guzzi_contcert.take(
                                    cert=self.shared.cert,
                                    virtual_count=self.shared.virtual_count_partition[
                                        self.id
                                    ],
                                    lambda_trace_logger=self.shared.lambda_trace_logger,
                                )
                                return cert

                        case ErrorState(msg=msg):
                            raise Exception(msg)

                with self.shared.buffer_lock:
                    item = self.shared.buffer[buffer_index]

                def schedule_item() -> ContCert:
                    return self.downstream.notify(
                        init_on_next(
                            item=item,
                            trampoline=notification.p_trampoline,
                            item_scheduler=notification.p_item_scheduler,
                            observer=self,
                        )
                    )

                return notification.p_item_scheduler.schedule(
                    guzzi_scheduler.init_task(
                        callable=schedule_item,
                        virtual_count=self.virtual_count,
                        async_index=self.async_index,
                        cancellation=None, # todo: complete this
                    )
                )

            case SingleOnError():
                # todo: handle error
                raise NotImplementedError
