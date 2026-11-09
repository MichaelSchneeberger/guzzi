from __future__ import annotations
from collections import deque
from threading import Lock

from dataclasses import dataclass
from typing import Hashable, TypeVar, override

from guzzi_reactive_primitives.abc import FanOutNode
from guzzi_reactive_primitives.typing import BaseSubscribeArgs
import guzzi_contcert

from guzzi_flowable.flowable_tree.fan_out.share.key import ShareFlowableKey
from guzzi_flowable.flowable_tree.fan_out.share.state_machine import (
    init_transition,
    subscribe_transition,
)
from guzzi_flowable.flowable_tree.fan_out.share.subscription_state import (
    ShareFlowableState,
)
from guzzi_flowable.flowable_tree.observer import Observer
from guzzi_flowable.flowable_tree.fan_out.share.cancellable import ShareCancellation
from guzzi_flowable.flowable_tree.fan_out.share.request_observer import (
    ShareRequestObserver,
)
from guzzi_reactive_primitives.subscription_result import SubscriptionResult
from guzzi_flowable.flowable_tree.node import FlowableNode, SingleChildFlowableNode
from guzzi_flowable.flowable_tree.fan_out.share.shared_memory import ShareSharedMemory
from guzzi_flowable.flowable_tree.fan_out.share.observer import ShareObserver


S = TypeVar("S", contravariant=True)


@dataclass(frozen=True)
class ShareFlowableNode[S: ShareFlowableState, A: BaseSubscribeArgs, U, E](
    SingleChildFlowableNode[S, A, U, U, E],
    FanOutNode[S, A],
):
    child: FlowableNode[S, A, U, E]
    key: ShareFlowableKey

    @property
    @override
    def p_key(self) -> Hashable:
        return self.key

    @override
    def unsafe_subscribe(
        self,
        state: S,
        observer: Observer[U, E],
        args: A,
    ) -> tuple[S, SubscriptionResult]:
        if self.key not in state.p_share_flowable_observers:
            total_args: A = state.p_fanout_assign[self.key]  # pyright: ignore[reportAssignmentType]

            shared = ShareSharedMemory[U, E](
                virtual_count_partition={},
                total_virtual_count=total_args.p_virtual_count,
                async_index=args.p_async_index,
                upstream=None,  # pyright: ignore[reportArgumentType]
                cancellable=None,  # pyright: ignore[reportArgumentType]
                state_lock=Lock(),
                state=init_transition(),
                cert=None,  # pyright: ignore[reportArgumentType]
                buffer_lock=Lock(),
                first_index=0,
                buffer=deque(),
                contcert_logger=state.p_contcert_logger,
            )

            share_observer = ShareObserver(
                shared=shared,
                request_observers={},
            )

            n_state, result = self.child.unsafe_subscribe(
                args=args.update_basics(
                    virtual_count=shared.total_virtual_count,
                ),
                observer=share_observer,
                state=state.update_share_flowable_observers(
                    value=state.p_share_flowable_observers | {self.key: share_observer}
                ),
            )

            shared.cert = result.certificate
            shared.cancellable = result.cancellable
            id = 0

        else:
            share_observer = state.p_share_flowable_observers[self.key]
            shared = share_observer.shared
            n_state = state

            id = len(share_observer.request_observers)
            shared.state = subscribe_transition(state=shared.state, id=id)

        shared.virtual_count_partition[id] = args.p_virtual_count

        requested_observer = ShareRequestObserver(
            id=id,
            downstream=observer,
            shared=shared,
            async_index=args.p_async_index,
            virtual_count=args.p_virtual_count,
        )
        share_observer.request_observers[id] = requested_observer

        cancellable = ShareCancellation(id=id, shared=shared)

        cert, shared.cert = guzzi_contcert.take_with_error_logger(
            cert=shared.cert,
            virtual_count=args.p_virtual_count,
            logger=state.p_contcert_logger,
            total_virtual_count=shared.total_virtual_count,
            async_index=shared.async_index,
        )

        return n_state, SubscriptionResult(
            certificate=cert,
            cancellable=cancellable,
        )

    @property
    @override
    def p_child(self) -> FlowableNode[S, A, U, E]:
        return self.child


def init_share_flowable_node[S: ShareFlowableState, A: BaseSubscribeArgs, U, E](
    child: FlowableNode[S, A, U, E],
    key: ShareFlowableKey,
) -> ShareFlowableNode[S, A, U, E]:
    return ShareFlowableNode(child=child, key=key)
