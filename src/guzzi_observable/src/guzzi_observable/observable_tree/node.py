
from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TypeVar, override

from guzzi_reactive_primitives.abc import (
    DiscoverAndAssignNode,
    MergeMixin,
    LeaveNode,
    OneToOneNode,
)
from guzzi_reactive_primitives.discover_and_assign import FanInNode
from guzzi_reactive_primitives.subscription_result import SubscriptionResult

from guzzi_flowable.flowable_tree.observer import Observer


A = TypeVar("A", contravariant=True)

# when E1 is a supertype of E2 (i.e., E1 > E2, E2 can be assigned to E1), then
#   Flowable[E1] can be assigned to Flowable[E2] (Flowable[E2] > Flowable[E1])
# For example, Flowable[E | Exception] can be assigned to Flowable[E]
#   because (E | Exception) > E
E = TypeVar("E", contravariant=True)


class FlowableNode[S, A: MergeMixin, U, E](
    DiscoverAndAssignNode[S, A],
    ABC
):
    @abstractmethod
    def unsafe_subscribe(
        self,
        state: S,
        observer: Observer[U, E],
        args: A,
    ) -> tuple[S, SubscriptionResult]:
        """
        state: object that is passed through the entire tree structure
        """

