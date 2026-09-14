from abc import ABC, abstractmethod
from dataclasses import dataclass, replace
from typing import Any, Self, override

from guzzi_single.single_tree.base_subscribe_args import BaseSubscribeArgs, BaseSubscribeArgsImpl
from guzzi_single.single_tree.fan_out.mutex.mutex import Mutex
from guzzi_single.single_tree.fan_out.mutex.shared_memory import MutexSharedMemory

class MutexSubscribeArgs(BaseSubscribeArgs, ABC):
    @property
    @abstractmethod
    def p_mutexes(
        self,
    ) -> dict[Mutex, MutexSharedMemory[Any]]:  # pyright: ignore[reportExplicitAny]
        ...

    @abstractmethod
    def update_mutexes(
        self,
        mutexes: dict[
            Mutex, MutexSharedMemory[Any]  # pyright: ignore[reportExplicitAny]
        ],
    ) -> Self: ...



@dataclass(frozen=True)
class MutexSubscribeArgsImpl(BaseSubscribeArgsImpl, MutexSubscribeArgs):
    mutexes: dict[Mutex, MutexSharedMemory[Any]]

    @property
    @override
    def p_mutexes(
        self,
    ) -> dict[Mutex, MutexSharedMemory[Any]]:  # pyright: ignore[reportExplicitAny]
        return self.mutexes

    @override
    def update_mutexes(
        self,
        mutexes: dict[
            Mutex, MutexSharedMemory[Any]  # pyright: ignore[reportExplicitAny]
        ],
    ) -> Self:
        return replace(self, mutexes=mutexes)
