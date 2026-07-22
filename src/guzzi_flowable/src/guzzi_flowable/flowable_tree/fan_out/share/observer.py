from __future__ import annotations

from dataclasses import dataclass
from typing import override

import guzzi_contcert
from guzzi_contcert.typing import ContCert

from guzzi_flowable.cancellable import CancellationState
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
from guzzi_flowable.flowable_tree.fan_out.share.states import (
    ActiveState,
    CompletedState,
    ErrorState,
)
from guzzi_flowable.flowable_tree.fan_out.share.state_transitions import (
    OnNextTransition,
    OnNextAndCompleteTransition,
    OnCompletedTransition,
)
from guzzi_flowable.flowable_tree.fan_out.share.shared_memory import ShareSharedMemory
from guzzi_flowable.flowable_tree.fan_out.share.request_observer import (
    ShareRequestObserver,
)
import guzzi_scheduler


@dataclass
class ShareObserver[U, E](Observer[U, E]):
    shared: ShareSharedMemory[U, E]
    request_observers: dict[int, ShareRequestObserver[U, E]]
    cancellations: dict[int, CancellationState]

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

                transition = OnNextTransition(
                    child=None,  # pyright: ignore[reportArgumentType]
                )

                certs = []

                with self.shared.transition_lock:
                    transition.child = self.shared.transition
                    self.shared.transition = transition

                    match state := transition.get_state():
                        case ActiveState(
                            buffer_map=buffer_map,
                        ):
                            certs.append(self.shared.cert)
                            self.shared.cert = guzzi_contcert.init_empty_contcert(
                                async_index=self.shared.cert.p_async_index,
                            )

                        case _:
                            pass

                match state:
                    case ActiveState(
                        buffer_map=buffer_map,
                    ):
                        last_index = buffer_map.next_index - 1

                        # send item ready downstream
                        for upstream_id, buffer_idx in buffer_map.mapping.items():
                            if buffer_idx == last_index:
                                downstream = self.request_observers[upstream_id]

                                def schedule_item():
                                    cert = downstream.downstream.notify(
                                        init_on_next(
                                            item=notification.p_item,
                                            trampoline=notification.p_trampoline,
                                            item_scheduler=notification.p_item_scheduler,
                                            observer=downstream,
                                        )
                                    )
                                    return cert

                                match downstream.notification:
                                    case None:
                                        raise Exception("Not good")
                                    case _:
                                        cert = downstream.notification.p_item_scheduler.schedule(
                                            guzzi_scheduler.init_task(
                                                callable=schedule_item,
                                                virtual_count=downstream.virtual_count,
                                                async_index=downstream.async_index,
                                                cancellation=None,
                                            )
                                        )
                                        certs.append(cert)

                        return guzzi_contcert.merge(
                            certs,
                            lambda_trace_logger=self.shared.lambda_trace_logger,
                        )

                    case CompletedState():
                        pass

                    case ErrorState(msg=msg):
                        raise Exception(msg)

            case OnNextAndComplete():
                # print(f"on_next_and_complete({notification.p_item})")

                transition = OnNextAndCompleteTransition(
                    child=None,  # pyright: ignore[reportArgumentType]
                )

                certs = []

                with self.shared.transition_lock:
                    transition.child = self.shared.transition
                    self.shared.transition = transition

                match state := transition.get_state():
                    case ActiveState(
                        buffer_map=buffer_map,
                    ):
                        last_index = buffer_map.next_index

                        certs: list[ContCert] = [self.shared.cert] + list(
                            state.cancelled_certs
                        )

                        # send
                        for upstream_id, buffer_idx in buffer_map.mapping.items():
                            if buffer_idx == last_index:
                                downstream = self.request_observers[upstream_id]
                                cert = downstream.downstream.notify(
                                    init_on_next_and_complete(
                                        item=notification.p_item,
                                        trampoline=notification.p_trampoline,
                                        item_scheduler=notification.p_item_scheduler,
                                    )
                                )
                                certs.append(cert)

                        return guzzi_contcert.merge(
                            certs,
                            lambda_trace_logger=self.shared.lambda_trace_logger,
                        )

                    case ErrorState(msg=msg):
                        raise Exception(msg)

            case OnCompleted():
                transition = OnCompletedTransition(
                    child=None,  # type: ignore
                )

                with self.shared.transition_lock:
                    transition.child = self.shared.transition
                    self.shared.transition = transition

                match state := transition.get_state():
                    case ActiveState(
                        buffer_map=buffer_map,
                    ):
                        last_index = buffer_map.next_index

                        certs: list[ContCert] = [self.shared.cert] + list(
                            state.cancelled_certs
                        )

                        # send
                        for upstream_id, buffer_idx in buffer_map.mapping.items():
                            if buffer_idx == last_index:
                                downstream = self.request_observers[upstream_id]
                                cert = downstream.downstream.notify(
                                    init_on_completed(
                                        trampoline=notification.p_trampoline,
                                        item_scheduler=notification.p_item_scheduler,
                                    )
                                )
                                certs.append(cert)

                        return guzzi_contcert.merge(
                            certs,
                            lambda_trace_logger=self.shared.lambda_trace_logger,
                        )

                    case ErrorState(msg=msg):
                        raise Exception(msg)

            case OnError():
                transition = OnCompletedTransition(
                    child=None,  # pyright: ignore[reportArgumentType]
                )

                with self.shared.transition_lock:
                    transition.child = self.shared.transition
                    self.shared.transition = transition

                match state := transition.get_state():
                    case ActiveState(
                        buffer_map=buffer_map,
                    ):
                        last_index = buffer_map.next_index - 1

                        certs: list[ContCert] = [self.shared.cert] + list(
                            state.cancelled_certs
                        )

                        # send
                        for upstream_id, buffer_idx in buffer_map.mapping.items():
                            if buffer_idx == last_index:
                                downstream = self.request_observers[upstream_id]
                                cert = downstream.downstream.notify(
                                    init_on_error(
                                        exception=notification.p_exception,
                                        trampoline=notification.p_trampoline,
                                        item_scheduler=notification.p_item_scheduler,
                                    )
                                )
                                certs.append(cert)

                        return guzzi_contcert.merge(
                            certs,
                            lambda_trace_logger=self.shared.lambda_trace_logger,
                        )

                    case ErrorState(msg=msg):
                        raise Exception(msg)
