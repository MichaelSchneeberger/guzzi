from datetime import datetime
from typing import Never

from guzzi_scheduler.typing import InstantScheduler, Scheduler, Trampoline

from guzzi_single.single_tree.fan_out.mutex.mutex import Mutex
from guzzi_single.single_tree.fan_out.mutex.single_acquire import AcquireSingleNode
from guzzi_single.single_tree.fan_out.mutex.single_get_value import GetValueSingleNode
from guzzi_single.single_tree.fan_out.mutex.single_set_value import SetValueSingleNode
from guzzi_single.single_tree.fan_out.task.subject import TaskSubject
from guzzi_single.single_tree.node import SingleNode
from guzzi_single.single_tree.sources.get_default_scheduler import (
    init_get_default_scheduler,
)
from guzzi_single.single_tree.sources.get_trampoline import init_get_trampoline
from guzzi_single.single_tree.sources.schedule import (
    init_sleep,
    init_schedule_absolute,
    init_schedule_on,
    init_schedule_relative,
)
from guzzi_single.single_tree.base_state import BaseState
from guzzi_single.single_tree.sources.from_value import init_from_value
from guzzi_single.single_tree.base_subscribe_args import BaseSubscribeArgs
from guzzi_single.single.single import (
    AcquireMutexSingle,
    MutexSingle,
    Single,
    TaskSingle,
    init_single,
)


class create_task[S: BaseState = BaseState, A: BaseSubscribeArgs = BaseSubscribeArgs]:
    def __new__[U, E](
        cls,
        id: int,
        source: SingleNode[S, A, U, E],
    ) -> Single[S, A, U, Never]:

        task = TaskSubject(id=id, async_index=1)
        return TaskSingle(
            child=init_from_value(Single(child=task)), source=source, task=task
        )


class create_mutex[S: BaseState = BaseState, A: BaseSubscribeArgs = BaseSubscribeArgs]:
    def __new__[VU](
        cls,
        initial: VU,
        async_index: int,
    ) -> Single[S, A, Mutex, Never]:
        mutex = Mutex(id=1)
        return MutexSingle(child=init_from_value(mutex), mutex=mutex, initial=initial, async_index=async_index)


class acquire[S: BaseState = BaseState, A: BaseSubscribeArgs = BaseSubscribeArgs]:
    def __new__[U](
        cls,
        mutex: Mutex,
    ) -> Single[S, A, U, Never]:
        return AcquireMutexSingle(
            child=GetValueSingleNode(mutex=mutex),
            mutex=mutex,
        )


class set_value[S: BaseState = BaseState, A: BaseSubscribeArgs = BaseSubscribeArgs]:
    def __new__[VU](
        cls,
        mutex: Mutex,
        value: VU,
    ) -> Single[S, A, None, Never]:
        return init_single(SetValueSingleNode(
            mutex=mutex,
            value=value,
        ))


class from_value[S: BaseState = BaseState, A: BaseSubscribeArgs = BaseSubscribeArgs]:
    def __new__[U](
        cls,
        value: U,
    ) -> Single[S, A, U, Never]:
        return init_single(
            child=init_from_value(
                value=value,
            ),
        )


class get_default_scheduler[
    S: BaseState = BaseState,
    A: BaseSubscribeArgs = BaseSubscribeArgs,
]:
    def __new__(
        cls,
    ) -> Single[S, A, Scheduler, Never]:
        return init_single(
            child=init_get_default_scheduler(),
        )


class get_trampoline[
    S: BaseState = BaseState,
    A: BaseSubscribeArgs = BaseSubscribeArgs,
]:
    def __new__(
        cls,
    ) -> Single[S, A, Trampoline, Never]:
        return init_single(
            child=init_get_trampoline(),
        )


def schedule_on[S: BaseState, A: BaseSubscribeArgs](
    scheduler: InstantScheduler,
) -> Single[S, A, InstantScheduler, Exception]:
    return init_single(
        init_schedule_on(
            scheduler=scheduler,
        )
    )


def sleep[S: BaseState, A: BaseSubscribeArgs, E](
    duetime: float,
) -> Single[S, A, Scheduler, Exception]:
    return init_single(
        child=init_sleep(
            duetime=duetime,
        )
    )


def schedule_relative[S: BaseState, A: BaseSubscribeArgs](
    duetime: float,
    scheduler: Scheduler,
) -> Single[S, A, Scheduler, Never]:
    return init_single(
        child=init_schedule_relative(
            duetime=duetime,
            scheduler=scheduler,
        ),
    )


def schedule_absolute[S: BaseState, A: BaseSubscribeArgs, E](
    duetime: datetime,
    scheduler: Scheduler,
) -> Single[S, A, Scheduler, Exception]:
    return init_single(
        child=init_schedule_absolute(
            scheduler=scheduler,
            duetime=duetime,
        ),
    )


# class zip[S: State, A: SubscribeArgs, U, E]:
#     def __new__(
#             cls,
#             children: tuple[SingleNode[S, A, U, E], ...],
#             # stacks: tuple[StackSummary, ...] | None = None,
#     ) -> Single[S, A, list[U], E | Exception]:
#         # if stacks is None:
#         #     stacks = tuple()
#
#         return init_rx_single(
#             child=Zip(
#                 children=children,
#                 # stack=stack,
#             )
#         )
