from __future__ import annotations

from threading import Lock
from typing import override

from dataclasses import dataclass

from guzzi_reactive_primitives.cancellable import init_cancellation_state
from guzzi_reactive_primitives.subscription_result import SubscriptionResult
from guzzi_flowable.state import State
from guzzi_flowable.flowable_tree.base_subscribe_args import BaseSubscribeArgs
from guzzi_flowable.flowable_tree.node import FlowableNode, SingleChildFlowableNode
from guzzi_flowable.flowable_tree.operations.buffer.observer import BufferObserver
from guzzi_flowable.flowable_tree.operations.buffer.states import LoopInactive
from guzzi_flowable.flowable_tree.operations.buffer.state_transitions import ToStateTransition


@dataclass(frozen=True)
class BufferImpl[V](SingleChildFlowableNode[V, V]):
    child: FlowableNode[V]
    buffer_size: int | None
    
    @override
    def unsafe_subscribe(
        self,
        state: State,
        args: BaseSubscribeArgs[V],
    ):
        loop_cancellation = init_cancellation_state()

        observer = BufferObserver(
            transition=None,
            upstream_cancellable=None,
            lock=Lock(),
            observer=args.observer,
            loop_cancellation=loop_cancellation,
            virtual_count=args.p_virtual_count,
            buffer=[],
            buffer_size=self.buffer_size,
        )

        state, result = self.child.unsafe_subscribe(
            state=state, 
            args=args.update_basics(
                observer=observer,
            ),
        )

        observer.upstream_cancellable = result.cancellable
        observer.transition = ToStateTransition(state=LoopInactive())

        return state, SubscriptionResult(
            certificate=result.certificate,
            cancellable=observer,
        )
    

    
def init_buffer[V](
    child: FlowableNode[V],
    buffer_size: int | None = None,
):
    return BufferImpl(
        child=child,
        buffer_size=buffer_size,
    )
