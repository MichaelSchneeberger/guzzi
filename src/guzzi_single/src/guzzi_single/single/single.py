
from __future__ import annotations

from collections.abc import Generator
from dataclasses import dataclass, replace
from typing import Callable, Self, override

from guzzi_reactive_primitives.abc import DefaultNode

from guzzi_contcert.typing import ContCert

from guzzi_single.single_tree.fan_out.mutex.mutex import Mutex
from guzzi_single.single_tree.fan_out.mutex.single_acquire import AcquireSingleNode
from guzzi_single.single_tree.fan_out.mutex.single_mutex import MutexSingleNode
from guzzi_single.single_tree.fan_out.share import ShareSingleNode
from guzzi_single.single_tree.fan_out.task.single import init_connectable_node
from guzzi_single.single_tree.fan_out.task.subject import TaskSubject
from guzzi_single.single_tree.observer import Observer
from guzzi_single.single_tree.operations.flat_map import init_flat_map
from guzzi_single.single_tree.node import SingleNode, SingleChildSingleNode
from guzzi_single.single_tree.base_state import BaseState
from guzzi_single.single_tree.base_subscribe_args import BaseSubscribeArgs


# E = TypeVar("E", covariant=True)
# E1 = TypeVar("E1", contravariant=True)

@dataclass(frozen=True)
class Single[S: BaseState, A: BaseSubscribeArgs, U, E](
        SingleChildSingleNode[S, A, U, U, E, E],
        DefaultNode[S],
):
    child: SingleNode[S, A, U, E]

    # used for the donotation.do notation
    def __iter__(self) -> Generator[None, None, U]: ...

    def __await__(self) -> Generator[Self, None, U]:
        first = yield self
        return first

    def copy[V, E1](self, child: SingleNode[S, A, V, E1]) -> Single[S, A, V, E1]:
        return replace(self, child=child)

    """ Implement abstract methods from SingleNode """

    @override
    def subscribe(
        self,
        state: S,
        observer: Observer[U, E],
        args: A,
    ) -> tuple[S, ContCert]:
        return self.p_child.subscribe(state=state, observer=observer, args=args)

    """ Operations """

    def flat_map[V, E1](
        self,
        func: Callable[[U], Single[S, A, V, E1]],
    ):
        child = init_flat_map(
            child=self.child, 
            func=func, 
            index=1,
        )

        return self.copy(
            child=child,
        )

    def share(self):
        return self.copy(ShareSingleNode(child=self.child))

    """ Implement abstract methods from SingleChildSingleNode """

    # def create_task(self):
    #     task = TaskSubject(id=1, async_index=1)
    #     return TaskSingle(child=init_from_value(Single(child=task)), source=self.child, task=task)

    # def create_mutex[VU](self, initial: VU):
    #     mutex = Mutex(id=1)
    #     return MutexSingle(child=init_from_value(mutex), mutex=mutex, initial=initial)

    @property
    @override
    def p_child(self) -> SingleNode[S, A, U, E]:
        return self.child



@dataclass(frozen=True)
class TaskSingle[S: BaseState, A: BaseSubscribeArgs, U, E, TU, TE](Single[S, A, U, E]):
    source: SingleNode[S, A, TU, TE]
    task: TaskSubject[S, A, TU, TE]

    @override
    def flat_map[V, E1](
        self,
        func: Callable[[U], Single[S, A, V, E1]],
    ):
        child = init_flat_map(
            child=self.child, 
            func=func, 
            index=1,
        )

        child = init_connectable_node(
            child=child,
            source=self.source,
            task=self.task,
        )

        return self.copy(
            child=child,
        )


@dataclass(frozen=True)
class MutexSingle[S: BaseState, A: BaseSubscribeArgs, U, E, VU](Single[S, A, U, E]):
    mutex: Mutex
    initial: VU
    async_index: int

    @override
    def flat_map[V, E1](
        self,
        func: Callable[[U], Single[S, A, V, E1]],
    ):
        child = init_flat_map(
            child=self.child, 
            func=func, 
            index=1,
        )

        child = MutexSingleNode(
            child=child,
            mutex=self.mutex,
            initial=self.initial,
            async_index=self.async_index,
        )

        return self.copy(
            child=child,
        )


@dataclass(frozen=True)
class AcquireMutexSingle[S: BaseState, A: BaseSubscribeArgs, U, E, VU](Single[S, A, U, E]):
    mutex: Mutex

    @override
    def flat_map[V, E1](
        self,
        func: Callable[[U], Single[S, A, V, E1]],
    ):
        child = init_flat_map(
            child=self.child, 
            func=func, 
            index=1,
        )

        child = AcquireSingleNode(
            child=child,
            mutex=self.mutex,
        )

        return self.copy(
            child=child,
        )


def init_single[S: BaseState, A: BaseSubscribeArgs, U, E](
    child: SingleNode[S, A, U, E],
) -> Single[S, A, U, E]:
    return Single(
        child=child,
    )


# def init_task[S: BaseState, A: BaseSubscribeArgs, U, E, TU, TE](
#     child: SingleNode[S, A, U, E],
#     source: SingleNode[S, A, TU, TE],
#     task: TaskSubject[S, A, TU, TE],
# ) -> Single[S, A, U, E]:
#     return TaskSingle(
#         child=child,
#         source=source,
#         task=task,
#     )
