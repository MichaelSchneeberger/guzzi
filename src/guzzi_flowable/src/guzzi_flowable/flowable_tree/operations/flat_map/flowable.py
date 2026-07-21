from __future__ import annotations

from threading import Lock
from typing import Callable

from dataclasses import dataclass
from donotation import do

from guzzi_flowable.utils.framesummary import FrameSummary, FrameSummaryMixin
from guzzi_flowable.state import State
from guzzi_flowable.flowable_tree.base_subscribe_args import BaseSubscribeArgs
from guzzi_flowable.flowable_tree.subscription_result import SubscriptionResult
from guzzi_flowable.flowable_tree.node import SingleChildFlowableNode, FlowableNode
from guzzi_flowable.flowable_tree.operations.flatmap.cancellable import FlatMapCancellable
from guzzi_flowable.flowable_tree.operations.flatmap.states import InitState
from guzzi_flowable.flowable_tree.operations.flatmap.state_transitions import ToStateTransition
from guzzi_flowable.flowable_tree.operations.flatmap.shared_memory import FlatMapSharedMemory
from guzzi_flowable.flowable_tree.operations.flatmap.observer import FlatMapObserver


@dataclass(frozen=True, repr=False)
class FlatMapFlowableNode[U, V](FrameSummaryMixin, SingleChildFlowableNode[U, V]):
    child: FlowableNode[S, U]
    func: Callable[[U], FlowableNode[V]]
    stack: tuple[FrameSummary, ...]

    @do()
    def unsafe_subscribe(
        self,
        state: State,
        args: BaseSubscribeArgs,
    ) -> tuple[State, SubscriptionResult]:
        shared = FlatMapSharedMemory(
            downstream=args.observer,
            lock=Lock(),
            transition=ToStateTransition(
                state=InitState(
                    # n_completed=0,
                    # n_children=0,
                    active_ids=tuple(),
                    certificates=tuple(),
                    is_outer_completed=False,
                ),
            ),
            cancellables={},
            upstream_cancellable=None,
        )

        state, result = self.child.unsafe_subscribe(
            state=state, args=args.copy(observer=FlatMapObserver(
                shared=shared,
                lock=Lock(),
                last_id=0,
                virtual_count=args.p_virtual_count,
                func=self.func,
                scheduler=args.scheduler,
                stack=self.stack,
                raise_immediately=state.raise_immediately,
            ))
        )

        shared.upstream_cancellable = result.cancellable

        return state, SubscriptionResult(
            cancellable=FlatMapCancellable(
                shared=shared,
            ),
            certificate=result.certificate,
        )


def init_flat_map_node[U, V](
    child: FlowableNode[S, U], 
    func: Callable[[U], FlowableNode[V]],
    stack: tuple[FrameSummary, ...],
):
    return FlatMapFlowableNode[U, V](child=child, func=func, stack=stack)
