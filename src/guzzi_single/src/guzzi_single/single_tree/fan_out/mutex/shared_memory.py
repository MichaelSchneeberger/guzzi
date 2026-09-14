from __future__ import annotations
from dataclasses import dataclass
from logging import Logger
from threading import Lock
from typing import Callable
from guzzi_contcert.typing import AsyncIndexTranslation, ContCert, ContCertLogger
from guzzi_scheduler.typing import LoopLikeScheduler, Trampoline
from guzzi_single.single_tree.fan_out.mutex.states import MutexState


@dataclass(frozen=False)
class MutexSharedMemory[U]:
    async_index: int
    contcert_logger: ContCertLogger
    error_logger: Logger
    async_translation: AsyncIndexTranslation
    counter_lock: Lock
    counter: int
    state_lock: Lock
    state: MutexState
    subscriptions: dict[int, Callable[[LoopLikeScheduler, Trampoline], ContCert]]
    cancellation_cert: dict[int, ContCert]
    value : U
