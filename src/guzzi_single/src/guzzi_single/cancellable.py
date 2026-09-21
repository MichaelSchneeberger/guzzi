# from abc import ABC, abstractmethod
# from typing import override
#
# from guzzi_contcert.typing import ContCert
# from guzzi_scheduler.abc import Cancellation
# from guzzi_scheduler.typing import LoopLikeScheduler
#
#
# class Cancellable(ABC):
#     @abstractmethod
#     def cancel(self, certificate: ContCert, item_scheduler: LoopLikeScheduler):
#         ...
#
#
# class CancellationState(Cancellation, Cancellable):
#     def __init__(self):
#         self._certificate: ContCert | None = None
#
#     @override
#     def cancel(self, certificate: ContCert, item_scheduler: LoopLikeScheduler):
#         self._certificate = certificate
#
#     @override
#     def is_cancelled(self) -> ContCert | None:
#         return self._certificate
#
#
# def init_cancellation_state():
#     return CancellationState()
#
#
# class EmptyCancellable(Cancellable):
#     @override
#     def cancel(self, certificate: ContCert, item_scheduler: LoopLikeScheduler):
#         pass
#
# def init_empty_cancellable():
#     return EmptyCancellable()
#
