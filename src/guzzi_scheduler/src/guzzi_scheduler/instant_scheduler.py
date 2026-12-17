from abc import ABC, abstractmethod
from typing import Callable

from guzzi_common.typing import ErrorTrace, StackSummary

from guzzi_contcert import capture_contcert_error_trace
from guzzi_contcert.abc import ContCertErrorTrace
from guzzi_contcert.typing import ContCert
from guzzi_scheduler.cancellation import Cancellation
from guzzi_scheduler.error_trace import capture_task_error_trace
from guzzi_scheduler.task import Task


class InstantScheduler(ABC):
    @abstractmethod
    def schedule(
        self,
        task: Task,
    ) -> ContCert | ErrorTrace: ...

    # @abstractmethod
    # def single_shot(
    #     self,
    #     callable: Callable[[], None],
    #     virtual_count: int,
    #     async_index: int,
    #     stack: StackSummary,
    #     cancellation: Cancellation | None = None,
    # ) -> None: ...

    def _execute_task(
        self,
        task: Task,
    ) -> None | ErrorTrace:
        # if task it cancelled, retrieve certificate from is_cancelled
        if task.cancellation and (cont_cert := task.cancellation.is_cancelled()):
            pass

        else:
            # call scheduled task
            cont_cert = task.callable()

            if not isinstance(cont_cert, ContCert):  # pyright: ignore[reportUnnecessaryIsInstance]
                error_msg = f"The callable {task.callable} returned non valid certificate {cont_cert}."
                # self.p_error_logger.error(error_msg)
                # return capture_error_trace(msg=error_msg)
                return capture_contcert_error_trace(
                    msg=error_msg,
                    stack_init=task.stack,
                )

        result = cont_cert.consume(
            virtual_count=task.virtual_count,
            async_index=task.async_index,
        )

        match result:
            case ContCertErrorTrace() as paired:
                error = capture_task_error_trace(
                    msg=paired.msg,
                    stack_cert=paired.stack_init,
                    stack_task=task.stack,
                )
                return error

            case _:
                pass
