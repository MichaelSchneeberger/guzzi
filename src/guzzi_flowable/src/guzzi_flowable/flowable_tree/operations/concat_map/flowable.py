from __future__ import annotations

from threading import Lock
from typing import Callable

from dataclasses import dataclass

from guzzi_flowable.state import State
from guzzi_flowable.flowable_tree.base_subscribe_args import BaseSubscribeArgs
from guzzi_flowable.flowable_tree.subscription_result import SubscriptionResult
from guzzi_flowable.flowable_tree.node import FlowableNode, SingleChildFlowableNode
from guzzi_flowable.flowable_tree.operations.concatmap.states import ActiveState
from guzzi_flowable.flowable_tree.operations.concatmap.state_transitions import ToStateTransition
from guzzi_flowable.flowable_tree.operations.concatmap.shared_memory import ConcatMapSharedMemory
from guzzi_flowable.flowable_tree.operations.concatmap.cancellable import ConcatMapCancellable
from guzzi_flowable.flowable_tree.operations.concatmap.observer import ConcatMapObserver



@dataclass(frozen=True)
class ConcatMapFlowable[U, V](SingleChildFlowableNode[U, V]):
    child: FlowableNode[S, U]
    func: Callable[[U], FlowableNode[V]]

    def unsafe_subscribe(
        self,
        state: State,
        args: BaseSubscribeArgs[V],
    ) -> tuple[State, SubscriptionResult]:
        transition = ToStateTransition(
            state=ActiveState(
                cancellable=None,  # type: ignore
            ),
        )

        shared = ConcatMapSharedMemory(
            upstream_cancellable=None,
            transition=transition,
            lock=Lock(),
        )

        n_state, result = self.child.unsafe_subscribe(
            state=state, 
            args=args.update_basics(
                observer=ConcatMapObserver(
                    downstream=args.observer,
                    func=self.func,
                    scheduler=args.scheduler,
                    shared=shared,
                    virtual_count=args.p_virtual_count,
                ),
            ), # type: ignore
        )

        shared.upstream_cancellable = result.cancellable

        cancellable = ConcatMapCancellable(
            shared=shared,
        )

        return n_state, SubscriptionResult(
            cancellable=cancellable,
            certificate=result.certificate,
        )


def init_concat_map[U, V](
    child: FlowableNode[S, U],
    func: Callable[[U], FlowableNode[V]],
):
    return ConcatMapFlowable(
        child=child,
        func=func,
    )
