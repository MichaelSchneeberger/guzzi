from __future__ import annotations

from dataclasses import dataclass
from typing import Never, override

from guzzi_common.abc import ErrorTrace
import guzzi_contcert
import guzzi_scheduler
from guzzi_contcert.typing import ContCert
from guzzi_reactive_primitives.typing import ItemScheduler

from guzzi_flowable.flowable_tree.request_notifications import (
    RequestNotification,
    init_request_next,
)
from guzzi_flowable.flowable_tree.request_observer import RequestObserver
from guzzi_flowable.flowable_tree.notifications import init_on_next
from guzzi_flowable.flowable_tree.observer import Observer
from guzzi_flowable.flowable_tree.fan_out.share.state_machine import (
    ActiveState,
    FirstRequestState,
    FromBufferState,
    UnexpectedState,
    request_transition,
)
from guzzi_flowable.flowable_tree.fan_out.share.shared_memory import ShareSharedMemory


@dataclass
class ShareRequestObserver[U, E](RequestObserver):
    id: int
    downstream: Observer[U, E]
    virtual_count: int
    async_index: int
    shared: ShareSharedMemory[U, E]
    # notification: SingleNotification[None, Never] | None

    @override
    def notify(
        self,
        notification: RequestNotification,
    ) -> ContCert:
        # self.notification = notification

        n_state: ActiveState | UnexpectedState | None = None
        opt_cert: ContCert | None = None

        def trampoline_request() -> ContCert:
            match opt_cert:
                case ContCert():
                    match n_state:
                        case FirstRequestState():
                            return self.shared.upstream.notify(
                                init_request_next(
                                    item_scheduler=notification.p_item_scheduler,
                                )
                            )

                        case ActiveState():
                            return opt_cert

                        case UnexpectedState(msg):
                            return self.shared.contcert_logger.error(
                                msg=msg,
                                virtual_count=self.shared.total_virtual_count,
                                async_index=self.shared.async_index,
                            )

                        case _:
                            pass

                case _:
                    pass

            return self.shared.contcert_logger.error(
                msg="Unexpected Case",
                virtual_count=self.shared.total_virtual_count,
                async_index=self.shared.async_index,
            )

        match notification.p_item_scheduler.trampoline.schedule(
            guzzi_scheduler.init_task(
                callable=trampoline_request,
                virtual_count=self.shared.total_virtual_count,
                async_index=self.shared.async_index,
                cancellation=None,
            ),
        ):
            case ContCert() as cert:
                opt_cert = cert

            case ErrorTrace() as error:
                opt_cert = self.shared.contcert_logger.error(
                    msg=error.format(),
                    virtual_count=self.shared.total_virtual_count,
                    async_index=self.shared.async_index,
                )

        virtual_count = self.shared.virtual_count_partition[self.id]

        with self.shared.state_lock:
            p_state = self.shared.state
            n_state = request_transition(
                state=p_state,
                id=self.id,
            )
            self.shared.state = n_state

            # the first downstream request must acquire a continuation certificate
            #   strictly before the next downstream request
            match n_state:
                case FromBufferState():
                    pass

                case _:
                    match n_state:
                        case FirstRequestState():
                            self.shared.cert = opt_cert
                        case _:
                            pass

                    # return guzzi_contcert.take_with_error_logger(
                    #     cert=self.shared.cert,
                    #     virtual_count=virtual_count,
                    #     logger=self.shared.contcert_logger,
                    #     total_virtual_count=self.shared.total_virtual_count,
                    #     async_index=self.shared.async_index,
                    # ):

                    match guzzi_contcert.take(
                        cert=self.shared.cert,
                        virtual_count=virtual_count,
                    ):
                        case (ContCert() as cert, ContCert() as rest):
                            self.shared.cert = rest
                            return cert

                        case ErrorTrace() as error:
                            return self.shared.contcert_logger.error(
                                msg=error.format(),
                                virtual_count=self.shared.total_virtual_count,
                                async_index=self.shared.async_index,
                            )

        match n_state:
            case FromBufferState():
                buffer_index = n_state.buffer_map.mapping[self.id]

                with self.shared.buffer_lock:
                    item = self.shared.buffer[buffer_index]

                def schedule_item(item_scheduler: ItemScheduler) -> ContCert:
                    return self.downstream.notify(
                        init_on_next(
                            item=item,
                            item_scheduler=item_scheduler,
                            observer=self,
                        )
                    )

                match notification.p_item_scheduler.schedule(
                    callable=schedule_item,
                    virtual_count=self.virtual_count,
                    async_index=self.async_index,
                    cancellation=None,  # todo: complete this
                ):
                    case ContCert() as cert:
                        return cert

                    case ErrorTrace() as error:
                        return self.shared.contcert_logger.error(
                            msg=error.format(),
                            virtual_count=self.shared.total_virtual_count,
                            async_index=self.shared.async_index,
                        )

