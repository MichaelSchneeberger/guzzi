from abc import ABC, abstractmethod
from typing import TypeVar

from guzzi_contcert.typing import ContCert
from guzzi_flowable.flowable_tree.notifications import (
    Notification,
)


E = TypeVar("E", contravariant=True)


class Observer[U, E](ABC):
    @abstractmethod
    def notify(
        self,
        notification: Notification[U, E],
    ) -> ContCert: ...
