from __future__ import annotations

from dataclasses import dataclass
from typing import override

from guzzi_common.typing import ErrorTrace
from guzzi_reactive_primitives.typing import ItemScheduler

import guzzi_contcert
from guzzi_contcert.typing import ContCert
from guzzi_flowable.flowable_tree.fan_out.share.state_machine import (
    ActiveState,
    CompletedState,
    UnexpectedState,
    on_completed_transition,
    on_error_transition,
    on_next_and_complete_transition,
    on_next_transition,
)

from guzzi_flowable.flowable_tree.observer import Observer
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
from guzzi_flowable.flowable_tree.fan_out.share.shared_memory import ShareSharedMemory
from guzzi_flowable.flowable_tree.fan_out.share.request_observer import (
    ShareRequestObserver,
)


@dataclass
class ShareObserver[U, E](Observer[U, E]):
    shared: ShareSharedMemory[U, E]
    request_observers: dict[int, ShareRequestObserver[U, E]]

    @override
    def notify(
        self,
        notification: Notification[U, E],
    ) -> ContCert:

        match notification:
            case OnNext():
                # print(f"on_next({notification.p_item})")

                self.shared.buffer.append(notification.p_item)
                self.shared.upstream = notification.p_observer

                certs: list[ContCert] = []
                # n_state: ShareState | None = None

                with self.shared.state_lock:
                    n_state = on_next_transition(self.shared.state)
                    self.shared.state = n_state

                    match n_state:
                        case ActiveState(
                            buffer_map=buffer_map,
                        ):
                            # reset shared cert
                            certs.append(self.shared.cert)
                            self.shared.cert = (
                                guzzi_contcert.init_empty_contcert(
                                    async_index=self.shared.cert.p_async_index,
                                )
                            )

                        case _:
                            pass


                match n_state:
                    case ActiveState(
                        buffer_map=buffer_map,
                    ):
                        last_index = buffer_map.next_index - 1

                        # send item to all pending downstream observers
                        for upstream_id, buffer_idx in buffer_map.mapping.items():
                            if buffer_idx == last_index:

                                request_observer = self.request_observers[upstream_id]

                                def schedule_item(item_scheduler: ItemScheduler):
                                    return request_observer.downstream.notify(
                                        init_on_next(
                                            item=notification.p_item,
                                            item_scheduler=item_scheduler,
                                            observer=request_observer,
                                        )
                                    )

                                match notification.p_item_scheduler.schedule(
                                    callable=schedule_item,
                                    virtual_count=request_observer.virtual_count,
                                    async_index=request_observer.async_index,
                                    cancellation=None,
                                ):
                                    case ContCert() as cert:
                                        pass

                                    case ErrorTrace() as error:
                                        cert = self.shared.contcert_logger.error(
                                            msg=error.format(),
                                            virtual_count=self.shared.total_virtual_count,
                                            async_index=self.shared.async_index,
                                        )

                                certs.append(cert)

                        match guzzi_contcert.merge(
                            certs,
                        ):
                            case ContCert() as cert:
                                pass

                            case ErrorTrace() as error:
                                cert = self.shared.contcert_logger.error(
                                    msg=error.format(),
                                    virtual_count=self.shared.total_virtual_count,
                                    async_index=self.shared.async_index,
                                )
                        return cert

                    case CompletedState():
                        return certs[0]

                    case UnexpectedState(msg=msg):
                        return self.shared.contcert_logger.error(
                            msg=msg,
                            virtual_count=self.shared.total_virtual_count,
                            async_index=self.shared.async_index,
                        )


            case OnNextAndComplete():
                # print(f"on_next_and_complete({notification.p_item})")
                self.shared.buffer.append(notification.p_item)

                certs: list[ContCert] = []

                with self.shared.state_lock:
                    n_state = on_next_and_complete_transition(self.shared.state)
                    self.shared.state = n_state

                match n_state:
                    case ActiveState(
                        buffer_map=buffer_map,
                    ):
                        certs = [self.shared.cert]

                        last_index = buffer_map.next_index - 1

                        # send item to all pending downstream observers
                        for upstream_id, buffer_idx in buffer_map.mapping.items():
                            if buffer_idx == last_index:

                                request_observer = self.request_observers[upstream_id]

                                def schedule_item(item_scheduler: ItemScheduler):
                                    return request_observer.downstream.notify(
                                        init_on_next_and_complete(
                                            item=notification.p_item,
                                            item_scheduler=item_scheduler,
                                        )
                                    )

                                match notification.p_item_scheduler.schedule(
                                    callable=schedule_item,
                                    virtual_count=request_observer.virtual_count,
                                    async_index=request_observer.async_index,
                                    cancellation=None,
                                ):
                                    case ContCert() as cert:
                                        pass

                                    case ErrorTrace() as error:
                                        cert = self.shared.contcert_logger.error(
                                            msg=error.format(),
                                            virtual_count=self.shared.total_virtual_count,
                                            async_index=self.shared.async_index,
                                        )

                                certs.append(cert)

                        match guzzi_contcert.merge(
                            certs,
                        ):
                            case ContCert() as cert:
                                pass

                            case ErrorTrace() as error:
                                cert = self.shared.contcert_logger.error(
                                    msg=error.format(),
                                    virtual_count=self.shared.total_virtual_count,
                                    async_index=self.shared.async_index,
                                )
                        return cert

                    case CompletedState():
                        return certs[0]

                    case UnexpectedState(msg=msg):
                        return self.shared.contcert_logger.error(
                            msg=msg,
                            virtual_count=self.shared.total_virtual_count,
                            async_index=self.shared.async_index,
                        )

            case OnCompleted():
                # print(f"on_completed()")

                certs: list[ContCert] = []

                with self.shared.state_lock:
                    n_state = on_completed_transition(self.shared.state)
                    self.shared.state = n_state

                match n_state:
                    case ActiveState(
                        buffer_map=buffer_map,
                    ):
                        certs = [self.shared.cert]

                        last_index = buffer_map.next_index

                        # send item to all pending downstream observers
                        for upstream_id, buffer_idx in buffer_map.mapping.items():
                            if buffer_idx == last_index:

                                request_observer = self.request_observers[upstream_id]

                                def schedule_item(item_scheduler: ItemScheduler):
                                    return request_observer.downstream.notify(
                                        init_on_completed(
                                            item_scheduler=item_scheduler,
                                        )
                                    )

                                match notification.p_item_scheduler.schedule(
                                    callable=schedule_item,
                                    virtual_count=request_observer.virtual_count,
                                    async_index=request_observer.async_index,
                                    cancellation=None,
                                ):
                                    case ContCert() as cert:
                                        pass

                                    case ErrorTrace() as error:
                                        cert = self.shared.contcert_logger.error(
                                            msg=error.format(),
                                            virtual_count=self.shared.total_virtual_count,
                                            async_index=self.shared.async_index,
                                        )

                                certs.append(cert)

                        match guzzi_contcert.merge(
                            certs,
                        ):
                            case ContCert() as cert:
                                pass

                            case ErrorTrace() as error:
                                cert = self.shared.contcert_logger.error(
                                    msg=error.format(),
                                    virtual_count=self.shared.total_virtual_count,
                                    async_index=self.shared.async_index,
                                )
                        return cert

                    case CompletedState():
                        return certs[0]

                    case UnexpectedState(msg=msg):
                        return self.shared.contcert_logger.error(
                            msg=msg,
                            virtual_count=self.shared.total_virtual_count,
                            async_index=self.shared.async_index,
                        )

            case OnError():
                # print(f"on_completed()")

                certs: list[ContCert] = []

                with self.shared.state_lock:
                    n_state = on_error_transition(self.shared.state)
                    self.shared.state = n_state

                match n_state:
                    case ActiveState(
                        buffer_map=buffer_map,
                    ):
                        certs = [self.shared.cert]

                        last_index = buffer_map.next_index

                        # send item to all pending downstream observers
                        for upstream_id, buffer_idx in buffer_map.mapping.items():
                            if buffer_idx == last_index:

                                request_observer = self.request_observers[upstream_id]

                                def schedule_item(item_scheduler: ItemScheduler):
                                    return request_observer.downstream.notify(
                                        init_on_error(
                                            exception=notification.p_exception,
                                            item_scheduler=item_scheduler,
                                        )
                                    )

                                match notification.p_item_scheduler.schedule(
                                    callable=schedule_item,
                                    virtual_count=request_observer.virtual_count,
                                    async_index=request_observer.async_index,
                                    cancellation=None,
                                ):
                                    case ContCert() as cert:
                                        pass

                                    case ErrorTrace() as error:
                                        cert = self.shared.contcert_logger.error(
                                            msg=error.format(),
                                            virtual_count=self.shared.total_virtual_count,
                                            async_index=self.shared.async_index,
                                        )

                                certs.append(cert)

                        match guzzi_contcert.merge(
                            certs,
                        ):
                            case ContCert() as cert:
                                pass

                            case ErrorTrace() as error:
                                cert = self.shared.contcert_logger.error(
                                    msg=error.format(),
                                    virtual_count=self.shared.total_virtual_count,
                                    async_index=self.shared.async_index,
                                )
                        return cert

                    case CompletedState():
                        return certs[0]

                    case UnexpectedState(msg=msg):
                        return self.shared.contcert_logger.error(
                            msg=msg,
                            virtual_count=self.shared.total_virtual_count,
                            async_index=self.shared.async_index,
                        )

