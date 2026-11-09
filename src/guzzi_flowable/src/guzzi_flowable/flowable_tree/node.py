from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TypeVar, override

from guzzi_reactive_primitives.abc import (
    DiscoverAndAssignNode,
    DiscoverAndAssignValue,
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


class FlowableNode[S, A: DiscoverAndAssignValue, U, E](
    DiscoverAndAssignNode[S, A], ABC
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


class FlowableLeave[S, A: DiscoverAndAssignValue, U, E](
    FlowableNode[S, A, U, E],
    LeaveNode[S, A],
    ABC,
): ...


class SingleChildFlowableNode[S, A: DiscoverAndAssignValue, U, V, E](
    FlowableNode[S, A, V, E],
    OneToOneNode[S, A],
    ABC,
):
    """
    Represents a state monad node with a single child.
    """

    @property
    @abstractmethod
    @override
    def p_child(self) -> FlowableNode[S, A, V, E]: ...


class MultiChildrenFlowableNode[S, A: DiscoverAndAssignValue, U, V, E](
    FlowableNode[S, A, V, E],
    FanInNode[S, A],
    ABC,
):
    """
    Represents a state monad node with two children.
    """


class TwoChildrenFlowableNode[S, A: DiscoverAndAssignValue, L, R, V, E](
    MultiChildrenFlowableNode[S, A, L | R, V, E],
    ABC,
):
    """
    Represents a state monad node with two children.
    """

    @property
    @abstractmethod
    def p_left(self) -> FlowableNode[S, A, L, E]: ...

    @property
    @abstractmethod
    def p_right(self) -> FlowableNode[S, A, R, E]: ...

    @property
    @override
    def p_children(self) -> tuple[FlowableNode[S, A, L | R, E], ...]:
        return (self.p_left, self.p_right)
