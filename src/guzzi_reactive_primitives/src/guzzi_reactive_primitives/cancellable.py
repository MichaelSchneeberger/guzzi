from abc import ABC, abstractmethod
from typing import override

from guzzi_contcert.typing import ContCert
from guzzi_scheduler.abc import Cancellation
from guzzi_reactive_primitives.item_scheduler import ItemScheduler


class Cancellable(ABC):
    @abstractmethod
    def cancel(
        self,
        certificate: ContCert,
        item_scheduler: ItemScheduler,
    ) -> None: ...


class CancellationState(Cancellation, Cancellable):
    def __init__(self):
        self._certificate: ContCert | None = None

    @override
    def cancel(
        self,
        certificate: ContCert,
        pair: ItemScheduler,
    ):
        self._certificate = certificate

    @override
    def is_cancelled(self) -> ContCert | None:
        return self._certificate


def init_cancellation_state():
    return CancellationState()
