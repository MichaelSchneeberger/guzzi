from __future__ import annotations

from abc import ABC
from dataclasses import dataclass
from typing import Callable, override


from guzzi_single.single.single import Single
from guzzi_single.single_tree.fan_out.task.single_connect import init_connectable_node
from guzzi_single.single_tree.fan_out.task.subject import TaskSubject
from guzzi_single.single_tree.fan_out.task.subscribe_args import (
    TaskCompositeSubscribeArgs,
)
from guzzi_single.single_tree.operations.flat_map import init_flat_map
from guzzi_single.single_tree.node import SingleNode
from guzzi_single.single_tree.base_state import BaseState
from guzzi_single.single_tree.operations.arg_counter import ArgCounterCompositeSubscribeArgs, ArgCounterSharedMemory, IncreaseArgCountSingleNode
from guzzi_single.single_tree.sources.from_error import init_from_error
from guzzi_single.single_tree.sources.from_value import init_from_value


class TaskSingleCompositeSubscribeArgs(
    TaskCompositeSubscribeArgs,
    ArgCounterCompositeSubscribeArgs,
    ABC,
):
    pass


@dataclass(frozen=True)
class TaskSingle[S: BaseState, A: TaskSingleCompositeSubscribeArgs, U, E, TU, TE](
    Single[S, A, U, E]
):
    async_index: int
    source: SingleNode[S, A, TU, TE]
    shared: ArgCounterSharedMemory

    @override
    def flat_map[V, E1](
        self,
        func: Callable[[U], Single[S, A, V, E1]],
    ):
        def flat_map_func(item: U):
            match self.shared.counter_value:
                case None:
                    return init_from_error[S, A, TU](None)

                case int():
                    subject = TaskSubject[S, A, TU, TE](
                        id=self.shared.counter_value,
                        async_index=self.async_index
                    )

                    child = init_flat_map(
                        child=init_from_value(item),
                        func=func,
                    )

                    return init_connectable_node(
                        child=child,
                        source=self.source,
                        subject=subject,
                    )

        child = init_flat_map(
            child=self.child,
            func=flat_map_func,
        )

        child = IncreaseArgCountSingleNode(child=child, shared=self.shared)

        return self.copy(
            child=child,
        )
