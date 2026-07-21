from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, Self, override

from guzzi_flowable.flowable_tree.observer import Observer
from guzzi_flowable.flowable_tree.fan_out.async_share.cancellable import AsyncShareCancellable
from guzzi_flowable.flowable_tree.fan_out.async_share.request_observer import (
    AsyncShareRequestObserver,
)
from guzzi_flowable.flowable_tree.fan_out.async_share.states import ActiveState, ErrorState
from guzzi_flowable.flowable_tree.fan_out.async_share.state_transitions import (
    SubscribeTransition,
)
from guzzi_flowable.flowable_tree.base_subscribe_args import BaseSubscribeArgs
from guzzi_flowable.flowable_tree.subscription_result import SubscriptionResult
from guzzi_flowable.flowable_tree.node import FlowableNode
from guzzi_flowable.flowable_tree.fan_out.async_share.observer import AsyncShareObserver
from guzzi_flowable.flowable_tree.base_state import BaseState


class AsyncShareSubscribeArgs(BaseSubscribeArgs, ABC):
    @property
    @abstractmethod
    def p_async_share_observers(
        self,
    ) -> dict[HotSubject[Any, Any, Any, Any], AsyncShareObserver[Any, Any]]:  # pyright: ignore[reportExplicitAny]
        ...

    @abstractmethod
    def update_async_share_observers(
        self,
        observers: dict[
            HotSubject[Any, Any, Any, Any], AsyncShareObserver[Any, Any]  # pyright: ignore[reportExplicitAny]
        ],
    ) -> Self: ...


@dataclass(frozen=True)
class HotSubject[S: BaseState, A: AsyncShareSubscribeArgs, U, E](
    FlowableNode[S, A, U, E]
):
    # An index is required
    id: int

    @override
    def unsafe_subscribe(
        self,
        state: S,
        observer: Observer[U, E],
        args: A,  # SubscribeArgs,
    ) -> tuple[S, SubscriptionResult]:
        if self not in args.p_async_share_observers:
            # todo: handle this case
            raise Exception("not good")

        share_observer: AsyncShareObserver[U, E] = args.p_async_share_observers[self]
        shared = share_observer.shared

        transition = SubscribeTransition(child=shared.transition)

        with shared.transition_lock:
            shared.transition = transition

        match p_state := transition.get_state():
            case ActiveState(counter=id):
                shared.virtual_count_partition[id] = args.p_virtual_count
                shared.async_index_partition[id] = args.p_async_index

                requested_observer = AsyncShareRequestObserver(
                    id=id,
                    downstream=observer,
                    shared=shared,
                )
                share_observer.request_observers[id] = requested_observer

                cert = shared.async_translation.increase(
                    virtual_count=args.p_virtual_count,
                    async_index=args.p_async_index,
                    stacks=tuple(),
                    lambda_trace_logger=state.p_lambda_trace_logger,
                )

                return state, SubscriptionResult(
                    certificate=cert,
                    cancellable=AsyncShareCancellable(id=id, shared=shared),
                )

            case ErrorState():
                raise Exception()


class init_hot_subject[S: BaseState, A: AsyncShareSubscribeArgs, U, E]:
    def __new__(cls, id: int) -> HotSubject[S, A, U, E]:
        return HotSubject(
            id=id,
        )
