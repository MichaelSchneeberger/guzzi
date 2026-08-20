from dataclasses import dataclass, field
import datetime
from typing import Callable

from guzzi_contcert import capture_stack_summary
from guzzi_contcert.error_trace import StackSummary
from guzzi_contcert.typing import ContCert

from guzzi_scheduler.cancellation import Cancellation


@dataclass
class Task:
    callable: Callable[[], ContCert] = field(compare=False)
    virtual_count: int = field(compare=False)
    async_index: int = field(compare=False)
    cancellation: Cancellation | None = field(compare=False)
    stack: StackSummary


def init_task(
    callable: Callable[[], ContCert],
    virtual_count: int,
    async_index: int,
    cancellation: Cancellation | None,
):
    return Task(
        callable=callable,
        virtual_count=virtual_count,
        async_index=async_index,
        cancellation=cancellation,
        stack=capture_stack_summary(),
    )


@dataclass(order=True)
class DelayedScheduledTask(Task):
    duetime: datetime.datetime
