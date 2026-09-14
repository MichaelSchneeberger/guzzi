
from abc import ABC, abstractmethod
from logging import Logger

from guzzi_common.typing import ErrorTrace

from guzzi_contcert.abc import ContCertErrorTrace
from guzzi_contcert.typing import ContCert
from guzzi_scheduler.error_trace import capture_contcert_error_trace
from guzzi_scheduler.task import Task


class InstantScheduler(ABC):
    @property
    @abstractmethod
    def p_error_logger(self) -> Logger: ...

    @abstractmethod
    def schedule(
        self,
        task: Task,
    ) -> ContCert | ErrorTrace: ...

    def _execute_task(
        self,
        task: Task,
    ) -> None:
        # if task it cancelled, retrieve certificate from is_cancelled
        if task.cancellation and (cont_cert := task.cancellation.is_cancelled()):
            pass

        else:
            # call scheduled task
            cont_cert = task.callable()

            if not isinstance(cont_cert, ContCert):  # pyright: ignore[reportUnnecessaryIsInstance]
                error_msg = f"The callable {task.callable} returned non valid certificate {cont_cert}."
                self.p_error_logger.error(error_msg)

        result = cont_cert.consume(
            virtual_count=task.virtual_count,
            async_index=task.async_index,
        )

        match result:
            case ContCertErrorTrace() as paired:
                error = capture_contcert_error_trace(
                    msg=paired.msg,
                    stack_cert=paired.stack_init,
                    stack_task=task.stack,
                )
                self.p_error_logger.error(error.format())
            case _:
                pass

