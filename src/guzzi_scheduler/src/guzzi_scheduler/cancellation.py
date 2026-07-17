
from abc import ABC, abstractmethod

from guzzi_contcert.contcert import ContCert


class Cancellation(ABC):
    """Used to cancel a task scheduled on a rxscheduler."""

    @abstractmethod
    def is_cancelled(self) -> ContCert | None: ...
