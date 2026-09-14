from dataclasses import dataclass
from typing import override
from guzzi_contcert.typing import ContCert

from guzzi_single.single_tree.fan_out.task.shared_memory import TaskSharedMemory
from guzzi_single.single_tree.fan_out.task.state_transitions import (
    on_success_transition,
)
from guzzi_single.single_tree.fan_out.task.states import OnSuccessState, UnexpectedState
from guzzi_single.single_tree.notifications import Notification, OnError, OnSuccess
from guzzi_single.single_tree.observer import Observer


@dataclass
class TaskObserver[U, E](Observer[U, E]):
    shared: TaskSharedMemory[U, E]

    @override
    def notify(
        self,
        notification: Notification[U, E],
    ) -> ContCert:
        def log_error(msg: str):
            return self.shared.contcert_logger.error(
                msg,
                virtual_count=self.shared.async_translation.virtual_count,
                async_index=self.shared.async_translation.async_index,
            )

        match notification:
            case OnSuccess():
                self.shared.value = notification.p_item

            case OnError():
                self.shared.exception = notification.p_exception

        with self.shared.state_lock:
            state = on_success_transition(self.shared.state)
            self.shared.state = state

        match state:
            case OnSuccessState():
                # collect cancelled downstream observers
                certs: list[ContCert] = [
                    self.shared.cancellation_cert[idx] for idx in state.cancelled
                ]

                for id in state.subscribed:
                    cert = self.shared.downstream[id].notify(
                        notification,
                    )
                    certs.append(cert)

                if len(certs) == 0:
                    certs=None

                consume_result = self.shared.async_translation.consume(
                    cert=certs,
                )

                match consume_result:
                    case ContCert():
                        return consume_result

                    case ErrorTrace():
                        return log_error(consume_result.format())

            # do not send notification downstream
            case UnexpectedState(msg=msg):
                return log_error(msg)
