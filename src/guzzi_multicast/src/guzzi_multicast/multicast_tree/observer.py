from abc import ABC, abstractmethod
from typing import TypeVar

from guzzi_contcert.typing import ContCert
from guzzi_multicast.multicast_tree.notifications import (
    NotificationNext,
    NotificationNextAndComplete,
    NotificationTerminate,
)


E = TypeVar("E", contravariant=True)


class Observer[U, R, E](ABC):
    @abstractmethod
    def notify_next(
        self,
        notification: NotificationNext[U],
    ) -> R: ...

    # @abstractmethod
    # def notify_next_and_complete(
    #     self,
    #     notification: NotificationNextAndComplete[U],
    # ) -> tuple[R, ContCert]: ...

    @abstractmethod
    def notify_last(
        self,
        notification: NotificationTerminate[E],
    ) -> ContCert: ...

