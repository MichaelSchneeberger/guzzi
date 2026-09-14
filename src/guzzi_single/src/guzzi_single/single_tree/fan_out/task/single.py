from __future__ import annotations
from threading import Lock

from dataclasses import dataclass
from typing import override

from guzzi_contcert import init_async_index_translation
from guzzi_contcert.errors import ErrorTrace
from guzzi_single.single_tree.base_state import BaseState
from guzzi_single.single_tree.base_subscribe_args import (
    BaseSubscribeArgs,
    init_subscribe_args,
)
from guzzi_single.single_tree.fan_out.task.cancellable import ConnectableCancellable
from guzzi_single.single_tree.fan_out.task.observer import TaskObserver
from guzzi_single.single_tree.fan_out.task.shared_memory import TaskSharedMemory
from guzzi_single.single_tree.fan_out.task.state_transitions import init_state
from guzzi_single.single_tree.fan_out.task.subject import TaskSubject
from guzzi_single.single_tree.fan_out.task.subscribe_args import TaskSubscribeArgs
from guzzi_single.single_tree.node import SingleChildSingleNode, SingleNode
from guzzi_single.single_tree.observer import Observer
from guzzi_single.single_tree.subscription_result import SubscriptionResult


@dataclass(frozen=True)
class ConnectSingleNode[S: BaseState, A: TaskSubscribeArgs, U, E, TU, TE](
    SingleChildSingleNode[S, A, U, U, E, E]
):
    task: TaskSubject[S, A, TU, TE]
    source: SingleNode[S, BaseSubscribeArgs, TU, TE]
    child: SingleNode[S, A, U, E]

    @override
    def subscribe(
        self,
        state: S,
        observer: Observer[U, E],
        args: A,
    ) -> tuple[S, SubscriptionResult]:

        if self.task in args.p_task_observers:
            # todo: log error, only subscribe to child
            raise Exception("Task is already used")

        source_async_index = args.p_async_index + 1

        # n_args = init_subscribe_args(
        #     virtual_count=1,
        #     async_index=source_async_index,
        #     scheduler=args.p_scheduler,
        #     lambda_stack=args.p_lambda_stack,
        # )
        n_args = args.update_basics(

            virtual_count=1,
            async_index=source_async_index,
        )

        shared = TaskSharedMemory[U, E](
            contcert_logger=state.p_error_logger,
            async_translation=init_async_index_translation(
                virtual_count=1,
                async_index=source_async_index,
            ),
            state_lock=Lock(),
            state=init_state(),
            downstream={},
            upstream_cancellable=None,
            cancellation_cert={},
            value=None,
            exception=None,
        )

        task_observer = TaskObserver[U, E](
            shared=shared,
        )

        n_state, result_source = self.source.subscribe(
            state=state,
            observer=task_observer,
            args=n_args,
        )

        shared.upstream_cancellable = result_source.cancellable

        match exc := shared.async_translation.activate(
            cert=result_source.certificate,
        ):
            case ErrorTrace():
                state.p_error_logger.underlying.error(exc.format())
            case _:
                pass

        n_state, result_child = self.child.subscribe(
            state=state,
            observer=observer,
            args=args.update_task_observers(
                task_observers=args.p_task_observers | {self.task: task_observer},
            ),
        )

        child_cancellable = ConnectableCancellable(
            shared=shared,
            upstream_cancellable=result_child.cancellable,
        )

        return n_state, SubscriptionResult(
            certificate=result_child.certificate,
            cancellable=child_cancellable,
        )

    @property
    @override
    def p_child(self) -> SingleNode[S, A, U, E]:
        return self.child


def init_connectable_node[S: BaseState, A: TaskSubscribeArgs, U, E, TU, TE](
    child: SingleNode[S, A, U, E],
    source: SingleNode[S, BaseSubscribeArgs, TU, TE],
    task: TaskSubject[S, A, TU, TE],
):
    return ConnectSingleNode(
        child=child,
        source=source,
        task=task,
    )
