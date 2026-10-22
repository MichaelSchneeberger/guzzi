from dataclasses import dataclass
from typing import override
from guzzi_common.abc import ErrorTrace
from guzzi_reactive_primitives.typing import ItemScheduler
from guzzi_contcert import merge
from guzzi_contcert.typing import ContCert
from guzzi_reactive_primitives.cancellable import Cancellable
from guzzi_single.single_tree.fan_out.task.shared_memory import TaskSharedMemory
from guzzi_single.single_tree.fan_out.task.states import (
    cancel_outer_transition,
    cancel_transition,
)
from guzzi_single.single_tree.fan_out.task.states import ActiveState, CancelledState


@dataclass
class ConnectableCancellable[U, E](Cancellable):
    shared: TaskSharedMemory[U, E]
    upstream_cancellable: Cancellable

    @override
    def cancel(self, certificate: ContCert, item_scheduler: ItemScheduler):
        with self.shared.state_lock:
            state = cancel_outer_transition(self.shared.state)
            self.shared.state = state

        match state:
            case CancelledState():
                certs = self.shared.cancellation_cert.values()

                match merge(certs):
                    case ContCert() as cert:
                        pass

                    case ErrorTrace() as error:
                        cert = self.shared.contcert_logger.error(
                            msg=error.format(),
                            virtual_count=self.shared.async_translation.virtual_count,
                            async_index=self.shared.async_translation.async_index,
                        )

                match self.shared.upstream_cancellable:
                    case Cancellable():
                        # cancel task upstream
                        self.shared.upstream_cancellable.cancel(cert, item_scheduler)

                    case None:
                        self.shared.contcert_logger.underlying.error(
                            "Unexpected: Upstream Cancellable is None"
                        )

            case _:
                pass

        # cancel connectable upstream
        self.upstream_cancellable.cancel(certificate, item_scheduler)


@dataclass
class TaskSubscriptionCancellable[U, E](Cancellable):
    shared: TaskSharedMemory[U, E]

    # downstream ID
    id: int

    @override
    def cancel(self, certificate: ContCert, item_scheduler: ItemScheduler):
        with self.shared.state_lock:
            state = cancel_transition(self.shared.state, id=self.id)
            self.shared.state = state

        match state:
            case CancelledState():
                certs = self.shared.cancellation_cert.values()
                match merge(certs):
                    case ErrorTrace() as error:
                        cert = self.shared.contcert_logger.error(
                            msg=error.format(),
                            virtual_count=self.shared.async_translation.virtual_count,
                            async_index=self.shared.async_translation.async_index,
                        )

                    case ContCert() as cert:
                        pass

                match self.shared.upstream_cancellable:
                    case Cancellable():
                        # cancel task upstream
                        self.shared.upstream_cancellable.cancel(cert, item_scheduler)

                    case None:
                        self.shared.contcert_logger.underlying.error(
                            "Unexpected: Upstream Cancellable is None"
                        )

            case _:
                pass
