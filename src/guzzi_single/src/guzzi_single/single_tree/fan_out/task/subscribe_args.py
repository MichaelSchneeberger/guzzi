from abc import ABC, abstractmethod
from dataclasses import dataclass, replace
from typing import Any, Self, override

from guzzi_reactive_primitives.base_subscribe_args import BaseSubscribeArgs
from guzzi_single.single_tree.fan_out.task.observer import TaskObserver

class TaskSubscribeArgs(ABC):
    @property
    @abstractmethod
    def p_task_observers(
        self,
    ) -> dict[int, TaskObserver[Any, Any]]:  # pyright: ignore[reportExplicitAny]
        ...

    @abstractmethod
    def update_task_observers(
        self,
        task_observers: dict[
            int, TaskObserver[Any, Any]  # pyright: ignore[reportExplicitAny]
        ],
    ) -> Self: ...


@dataclass(frozen=True)
class TaskSubscribeArgsImpl(TaskSubscribeArgs):
    task_observers: dict[int, TaskObserver[Any, Any]]  # pyright: ignore[reportExplicitAny]

    @property
    @override
    def p_task_observers(
        self,
    ) -> dict[int, TaskObserver[Any, Any]]:  # pyright: ignore[reportExplicitAny]
        return self.task_observers

    @override
    def update_task_observers(
        self,
        task_observers: dict[
            int, TaskObserver[Any, Any]  # pyright: ignore[reportExplicitAny]
        ],
    ) -> Self:
        return replace(self, task_observers=task_observers)


class TaskCompositeSubscribeArgs(BaseSubscribeArgs, TaskSubscribeArgs, ABC):
    pass
