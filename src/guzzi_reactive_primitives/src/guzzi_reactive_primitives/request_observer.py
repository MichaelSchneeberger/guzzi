from abc import ABC, abstractmethod
from typing import TypeVar

from guzzi_reactive_primitives.request_notifications import RequestNotification

from guzzi_contcert.typing import ContCert

# subscribe(notificaiton: Notificaiton[U, E1])
# then it can be called with
#   notification = OnError[E1 | E2]
# when E1 > E2, then Observer[E2] > Observer[E1]
E = TypeVar("E", contravariant=True)

class RequestObserver(ABC):
    @abstractmethod
    def notify(
        self,
        notification: RequestNotification,
    ) -> ContCert: ...

