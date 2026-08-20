
from abc import ABC, abstractmethod
from logging import Logger

from guzzi_contcert.errors import ErrorTrace
from guzzi_contcert.typing import ContCert
from guzzi_scheduler.task import Task


class InstantScheduler(ABC):
    @property
    @abstractmethod
    def p_error_logger(self) -> Logger: ...

    @abstractmethod
    def schedule(
        self,
        task: Task,
    ) -> ContCert: ...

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
                raise AssertionError(
                    f"The callable {task.callable} returned non valid certificate {cont_cert}."
                )

        result = cont_cert.consume(
            virtual_count=task.virtual_count,
            async_index=task.async_index,
            stack=task.stack,
        )

        match result:
            case ErrorTrace():
                self.p_error_logger.error(result.format())
            case _:
                pass

