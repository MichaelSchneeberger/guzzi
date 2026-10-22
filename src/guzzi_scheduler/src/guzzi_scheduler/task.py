from dataclasses import dataclass, field
import datetime
from typing import Callable

from guzzi_common import capture_stack_summary
from guzzi_common.typing import StackSummary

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
    stack: StackSummary | None = None,
):
    if stack is None:
        stack = capture_stack_summary()

    return Task(
        callable=callable,
        virtual_count=virtual_count,
        async_index=async_index,
        cancellation=cancellation,
        stack=stack,
    )


@dataclass(order=True)
class DelayedScheduledTask(Task):
    duetime: datetime.datetime
