from abc import ABC, abstractmethod
import datetime

from guzzi_common.typing import ErrorTrace
from guzzi_contcert.typing import ContCert
from guzzi_scheduler.instant_scheduler import InstantScheduler
from guzzi_scheduler.task import Task


class Scheduler(InstantScheduler, ABC):
    @abstractmethod
    def now(self) -> datetime.datetime: ...

    @abstractmethod
    def schedule_relative(
        self,
        duetime: float,
        task: Task,
    ) -> ContCert | ErrorTrace: ...

    @abstractmethod
    def schedule_absolute(
        self,
        duetime: datetime.datetime,
        task: Task,
    ) -> ContCert | ErrorTrace: ...
