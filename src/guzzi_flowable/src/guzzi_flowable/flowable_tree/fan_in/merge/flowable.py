from __future__ import annotations

from collections import deque
from threading import Lock

from dataclasses import dataclass
from typing import override

from guzzi_contcert.typing import ContCert

from guzzi_flowable.cancellable import Cancellable
from guzzi_flowable.flowable_tree.observer import Observer
from guzzi_flowable.flowable_tree.base_state import BaseState
from guzzi_flowable.flowable_tree.fan_in.merge.cancellable import MergeCancellable
from guzzi_flowable.flowable_tree.base_subscribe_args import BaseSubscribeArgs
from guzzi_flowable.flowable_tree.subscription_result import SubscriptionResult
from guzzi_flowable.flowable_tree.node import MultiChildrenFlowableNode, FlowableNode
from guzzi_flowable.flowable_tree.fan_in.merge.states import ActiveState
from guzzi_flowable.flowable_tree.fan_in.merge.state_transitions import ToStateTransition
from guzzi_flowable.flowable_tree.fan_in.merge.shared_memory import MergeSharedMemory
from guzzi_flowable.flowable_tree.fan_in.merge.observer import MergeObserver


@dataclass(frozen=True)
class MergeFlowableNode[S: BaseState, A: BaseSubscribeArgs, U, E](MultiChildrenFlowableNode[S, A, U, U, E]):
    children: tuple[FlowableNode[S, U, E], ...]

    @override
    def unsafe_subscribe(
        self,
        state: S,
        observer: Observer[U, E],
        args: A,
    ) -> tuple[S, SubscriptionResult]:
        shared = MergeSharedMemory(
            downstream=observer,
            cancellables=None,  # pyright: ignore[reportArgumentType]
            transition=None,   # pyright: ignore[reportArgumentType]
            transition_lock=Lock(),
            certs=[],
            certs_lock=Lock(),
            notifications=deque(),
        )

        certificates: list[ContCert] = []
        cancellables: list[tuple[int, Cancellable]] = []
        active_ids: set[int] = set()

        for id, child in enumerate(self.children):
            active_ids.add(id)

            state, n_result = child.unsafe_subscribe(
                state=state,
                observer=MergeObserver(
                    shared=shared,
                    id=id,
                ),
                args=args,
            )

            if n_result.certificate:
                certificates.append(n_result.certificate)

            cancellables.append((id, n_result.cancellable))

        # certificate, *others = certificates
        shared.certs = certificates[1:]
        shared.transition = ToStateTransition(
            state=ActiveState(
                active_ids=active_ids,
                received_ids=tuple(),
            ),
        )
        shared.cancellables = dict(cancellables)

        cancellable = MergeCancellable(shared=shared)

        return state, SubscriptionResult(
            cancellable=cancellable,
            certificate=certificates[0],
        )

    @property
    @override
    def p_children(self) -> tuple[FlowableNode[S, U, E], ...]:
        return self.children


def init_merge_flowable_node[S: BaseState, A: BaseSubscribeArgs, U, E](
        children: tuple[FlowableNode[S, A, U, E], ...],
):
    return MergeFlowableNode[S, A, U, E](
        children=children,
    )
