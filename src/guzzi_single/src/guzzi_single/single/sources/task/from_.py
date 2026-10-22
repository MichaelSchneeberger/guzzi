
from guzzi_single.errors import SingleError
from guzzi_single.single.sources.task.task_single import TaskSingle, TaskSingleCompositeSubscribeArgs
from guzzi_single.single_tree.fan_out.task.subject import TaskSubject
from guzzi_single.single_tree.node import SingleNode
from guzzi_single.single_tree.operations.arg_counter import (
    GetArgCountSingleNode,
    ArgCounterSharedMemory,
)
from guzzi_single.single_tree.operations.map import init_map
from guzzi_single.single_tree.base_state import BaseState
from guzzi_single.single.single import (
    Single,
)


class create_task[
    S: BaseState = BaseState,
    A: TaskSingleCompositeSubscribeArgs = TaskSingleCompositeSubscribeArgs,
]:
    def __new__[U, E](
        cls,
        async_index: int,
        source: SingleNode[S, A, U, E],
    ) -> Single[S, A, Single[S, A, U, E], SingleError]:

        def map_to_subject(id: int) -> Single[S, A, U, E]:
            task = TaskSubject[S, A, U, E](id=id, async_index=async_index)

            return Single(child=task)

        shared = ArgCounterSharedMemory(counter_value=None)

        count_single = GetArgCountSingleNode[S, A](shared=shared)
        subject_single = init_map(count_single, map_to_subject)

        return TaskSingle[S, A, Single[S, A, U, E], SingleError, U, E](
        # return TaskSingle(
            child=subject_single,
            shared=shared,
            source=source,
            async_index=async_index,
        )
