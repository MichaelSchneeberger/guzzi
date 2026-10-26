from abc import ABC, abstractmethod
from typing import TypeVar

from guzzi_contcert.typing import ContCert
from guzzi_observable.observable_tree.notifications import (
    NotificationNext,
    NotificationLast,
)


E = TypeVar("E", contravariant=True)


class Observer[U, E](ABC):
    @abstractmethod
    def notify_next(
        self,
        notification: NotificationNext[U, E],
    ): ...

    @abstractmethod
    def notify_last(
        self,
        notification: NotificationLast[U, E],
    ) -> ContCert: ...

