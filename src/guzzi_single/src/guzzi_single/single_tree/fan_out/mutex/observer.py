from dataclasses import dataclass
from typing import override

from guzzi_common.abc import ErrorTrace
from guzzi_reactive_primitives.typing import ItemScheduler
from guzzi_contcert import init_async_index_translation
from guzzi_contcert.typing import ContCert
from guzzi_scheduler.typing import LoopLikeScheduler, Trampoline
from guzzi_reactive_primitives.cancellable import Cancellable
from guzzi_single.single_tree.fan_out.mutex.shared_memory import MutexSharedMemory
from guzzi_single.single_tree.fan_out.mutex.state_transitions import release_transition
from guzzi_single.single_tree.fan_out.mutex.states import (
    ActiveState,
    IdleState,
    UnexpectedState,
)
from guzzi_single.single_tree.notifications import Notification
from guzzi_single.single_tree.observer import Observer


@dataclass
class MutexObserver[U, E](Observer[U, E], Cancellable):
    shared: MutexSharedMemory[U]
    downstream: Observer[U, E]
    upstream: Cancellable | None
    id: int

    def release(
        self,
        item_scheduler: ItemScheduler,
        # trampoline: Trampoline,
        certificate: ContCert,
    ):
        def log_error(msg: str):
            return self.shared.contcert_logger.error(
                msg,
                virtual_count=self.shared.async_translation.virtual_count,
                async_index=self.shared.async_translation.async_index,
            )

        match self.shared.async_translation.decrease(certificate):
            case None:
                pass

            case ErrorTrace() as err:
                self.shared.error_logger.error(err.format())

        with self.shared.state_lock:
            state = release_transition(self.shared.state, self.id)
            self.shared.state = state

            async_translation = self.shared.async_translation

            match state:
                case IdleState():
                    self.shared.async_translation = init_async_index_translation(
                        virtual_count=async_translation.virtual_count,
                        async_index=async_translation.async_index,
                    )

        match state:
            # subscribe to the next pending source
            case ActiveState():
                upstream_cert = self.shared.subscriptions[state.current](
                    item_scheduler,
                )
                return upstream_cert

            # consume async index translation
            case IdleState():
                match async_translation.consume(certs=[]):
                    case ContCert() as cert:
                        return cert
                    case ErrorTrace() as err:
                        return log_error(err.format())

            case UnexpectedState(msg=msg):
                return log_error(msg)

    @override
    def cancel(self, certificate: ContCert, item_scheduler: ItemScheduler):
        # match self.shared.async_translation.decrease(certificate):
        #     case None:
        #         pass
        #
        #     case ErrorTrace() as err:
        #         self.shared.error_logger.error(err.format())

        cert = self.release(item_scheduler, certificate)

        match self.upstream:
            case Cancellable():
                self.upstream.cancel(cert, item_scheduler)

            case None:
                self.shared.error_logger.error("Upstream cancellable is None")

    @override
    def notify(
        self,
        notification: Notification[U, E],
    ) -> ContCert:
        downstream_cert = self.downstream.notify(notification)
        # match self.shared.async_translation.decrease(downstream_cert):
        #     case None:
        #         pass
        #
        #     case ErrorTrace() as err:
        #         self.shared.error_logger.error(err.format())

        return self.release(
            notification.p_item_scheduler,
            certificate=downstream_cert,
            # trampoline=notification.p_trampoline,
        )
