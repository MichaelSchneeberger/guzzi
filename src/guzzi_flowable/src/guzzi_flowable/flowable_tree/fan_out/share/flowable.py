from __future__ import annotations
from abc import ABC, abstractmethod
from collections import deque
from threading import Lock

from dataclasses import dataclass
from typing import Any, Self, TypeVar, override
import guzzi_contcert

from guzzi_flowable.flowable_tree.observer import Observer
from guzzi_flowable.flowable_tree.fan_out.share.cancellable import ShareCancellation
from guzzi_flowable.flowable_tree.fan_out.share.request_observer import ShareRequestObserver
from guzzi_flowable.flowable_tree.fan_out.share.state_transitions import (
    InitialTransition,
    SubscribeTransition,
)
from guzzi_flowable.flowable_tree.base_state import BaseState
from guzzi_flowable.flowable_tree.base_subscribe_args import BaseSubscribeArgs
from guzzi_flowable.flowable_tree.subscription_result import SubscriptionResult
from guzzi_flowable.flowable_tree.node import FlowableNode, SingleChildFlowableNode
from guzzi_flowable.flowable_tree.fan_out.share.shared_memory import ShareSharedMemory
from guzzi_flowable.flowable_tree.fan_out.share.observer import ShareObserver


class ShareFlowableState(BaseState, ABC):
    @property
    @abstractmethod
    def p_share_flowable_count(
        self,
    ) -> dict[ShareFlowableNode[Self, Any, Any, Any], int]: ...  # pyright: ignore[reportExplicitAny]

    @property
    @abstractmethod
    def p_min_async_index(
        self,
    ) -> dict[ShareFlowableNode[Self, Any, Any, Any], int]: ...  # pyright: ignore[reportExplicitAny]

    @property
    @abstractmethod
    def p_share_virtual_count(
        self,
    ) -> dict[ShareFlowableNode[Self, Any, Any, Any], int]: ...  # pyright: ignore[reportExplicitAny]

    @property
    @abstractmethod
    def p_async_index(
        self,
    ) -> dict[ShareFlowableNode[Self, Any, Any, Any], int]: ...  # pyright: ignore[reportExplicitAny]

    """
    Dictionary containing all shared Flowable nodes that are encountered during the subscription process.
    It maps the shared Flowable node to its observer created when first subscribing.
    When subscribing multiple times to the same Flowable node, the observer is used that is stored in the
    dictionary.

    This dictionary is modified during the subscription of a Flowable.
    """

    @property
    @abstractmethod
    def p_share_observers(
        self,
    ) -> dict[ShareFlowableNode[Self, Any, Any, Any], ShareObserver[Any, Any]]: ...  # pyright: ignore[reportExplicitAny]

    @abstractmethod
    def update_shared_flowable_data[A: BaseSubscribeArgs, U, E](
        self,
        flowable_count: dict[ShareFlowableNode[Self, A, U, E], int] | None = None,
        min_async_index: dict[ShareFlowableNode[Self, A, U, E], int] | None = None,
        virtual_count: dict[ShareFlowableNode[Self, A, U, E], int] | None = None,
        async_index: dict[ShareFlowableNode[Self, A, U, E], int] | None = None,
        share_observers: tuple[ShareFlowableNode[Self, A, U, E], ShareObserver[U, E]]
        | None = None,
    ) -> Self: ...


S = TypeVar("S", contravariant=True)


@dataclass(frozen=True)
class ShareFlowableNode[S: ShareFlowableState, A: BaseSubscribeArgs, U, E](
    SingleChildFlowableNode[S, A, U, U, E]
):
    child: FlowableNode[S, A, U, E]

    @override
    def discover(self, state: S) -> tuple[S, int]:
        # copy dictionary
        flowable_count_map = dict(state.p_share_flowable_count)
        async_index_map = dict(state.p_min_async_index)

        if self not in flowable_count_map:
            flowable_count_map[self] = 1
            state = state.update_shared_flowable_data(
                flowable_count=flowable_count_map,
            )
            state, min_async_index = self.child.discover(state)

            async_index_map[self] = min_async_index
            state = state.update_shared_flowable_data(
                min_async_index=async_index_map,
            )
            # return state, min_async_index

        else:
            flowable_count_map[self] += 1
            state = state.update_shared_flowable_data(
                flowable_count=flowable_count_map,
            )

        return state, state.p_min_async_index[self]

    @override
    def assign_virtual_count(
        self,
        state: S,
        virtual_count: int,
        async_index: int,
    ) -> S:
        flowable_count_map = dict(state.p_share_flowable_count)
        virtual_count_map = dict(state.p_share_virtual_count)
        async_index_map = dict(state.p_async_index)

        flowable_count_map[self] -= 1

        if self not in virtual_count_map:
            virtual_count_map[self] = virtual_count
        else:
            virtual_count_map[self] += virtual_count

        if self not in async_index_map:
            async_index_map[self] = async_index
        else:
            async_index_map[self] = min(async_index_map[self], async_index)

        state = state.update_shared_flowable_data(
            virtual_count=virtual_count_map,
            flowable_count=flowable_count_map,
            async_index=async_index_map,
        )

        if flowable_count_map[self] == 0:
            return self.child.assign_virtual_count(state, virtual_count_map[self], async_index_map[self])
        else:
            return state

    @override
    def unsafe_subscribe(
        self,
        state: S,
        observer: Observer[U, E],
        args: A,
    ) -> tuple[S, SubscriptionResult]:
        if self not in state.p_share_observers:
            # observer = state.p_share_observers[self]
            # shared = observer.shared

            # total_virtual_count = state.shared_virtual_count[self]

            shared = ShareSharedMemory[U, E](
                virtual_count_partition={},
                virtual_count=state.p_share_virtual_count[self],
                async_index=args.p_async_index,
                upstream=None,  # pyright: ignore[reportArgumentType]
                cancellable=None,  # pyright: ignore[reportArgumentType]
                cert_lock=Lock(),
                cert=None,  # pyright: ignore[reportArgumentType]
                transition_lock=Lock(),
                transition=InitialTransition(),
                buffer_lock=Lock(),
                first_index=0,
                buffer=deque(),
                stacks=tuple(),
                lambda_trace_logger=state.p_lambda_trace_logger,
            )

            share_observer = ShareObserver(
                shared=shared,
                request_observers={},
                cancellations={},
            )

            n_state, result = self.child.unsafe_subscribe(
                args=args.update_basics(
                    virtual_count=shared.virtual_count,
                ),
                observer=share_observer,
                state=state.update_shared_flowable_data(
                    share_observers=(self, share_observer)
                ),
            )

            shared.cert = result.certificate
            shared.cancellable = result.cancellable
            id = 0

        else:
            share_observer = state.p_share_observers[self]
            shared = share_observer.shared
            n_state = state

            id = len(share_observer.request_observers)
            shared.transition = SubscribeTransition(child=shared.transition, id=id)

        shared.virtual_count_partition[id] = args.p_virtual_count

        requested_observer = ShareRequestObserver(
            id=id,
            downstream=observer,
            shared=shared,
        )
        share_observer.request_observers[id] = requested_observer

        cancellable = ShareCancellation(id=id, shared=shared)

        cert, shared.cert = guzzi_contcert.take(
            cert=shared.cert,
            virtual_count=args.p_virtual_count,
            stacks=tuple(),
            lambda_trace_logger=state.p_lambda_trace_logger,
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
):
    return ShareFlowableNode(child=child)
