from __future__ import annotations

from threading import Lock
from typing import Callable, override

from dataclasses import dataclass

from guzzi_reactive_primitives.typing import BaseState, BaseSubscribeArgs

from guzzi_flowable.flowable_tree.observer import Observer
from guzzi_reactive_primitives.subscription_result import SubscriptionResult
from guzzi_flowable.flowable_tree.node import SingleChildFlowableNode, FlowableNode
from guzzi_flowable.flowable_tree.operations.flat_map.cancellable import (
    FlatMapCancellable,
)
from guzzi_flowable.flowable_tree.operations.flat_map.observer import FlatMapObserver
from guzzi_flowable.flowable_tree.operations.flat_map.shared_memory import (
    FlatMapSharedMemory,
)
from guzzi_flowable.flowable_tree.operations.flat_map.state_machine import init_transition


# @dataclass(frozen=True, repr=False)
# class FlatMapFlowableNode[U, V](FrameSummaryMixin, SingleChildFlowableNode[U, V]):
#     child: FlowableNode[S, U]


@dataclass(frozen=True, repr=False)
class FlatMapFlowableNode[S: BaseState, A: BaseSubscribeArgs, U, V, E](
    SingleChildFlowableNode[S, A, U, V, E]
):
    child: FlowableNode[S, A, U, E]
    func: Callable[[U], FlowableNode[S, A, V, E]]

    @override
    def unsafe_subscribe(
        self,
        state: S,
        observer: Observer[U, E],
        args: A,
    ) -> tuple[S, SubscriptionResult]:
        shared = FlatMapSharedMemory[U, V](
            downstream=observer,
            cancellables=None,  # pyright: ignore[reportArgumentType]
            state=init_transition(),
            state_lock=Lock(),
            certs=[],
            notifications={},
        )

        observer = FlatMapObserver(
            shared=shared,
            func=self.func,
            subscription_state=state,
            args=args,
        )

        state, result = self.child.unsafe_subscribe(
            state=state,
            observer=observer,
            args=args,
        )

        # TODO: implement this
        # shared.upstream_cancellable = result.cancellable

        return state, SubscriptionResult(
            cancellable=FlatMapCancellable(
                shared=shared,
            ),
            certificate=result.certificate,
        )

    @property
    @override
    def p_child(self):
        return self.child


def init_flat_map_node[S: BaseState, A: BaseSubscribeArgs, U, V, E](
    child: FlowableNode[S, A, U, E],
    func: Callable[[U], FlowableNode[S, A, V, E]],
):
    return FlatMapFlowableNode(
        child=child,
        func=func,
    )
