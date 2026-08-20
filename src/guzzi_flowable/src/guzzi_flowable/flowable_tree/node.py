from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TypeVar, override

# from guzzi_flowable.flowable_tree.assignvirtualcount import AssignVirtualCount
from guzzi_flowable.flowable_tree.observer import Observer
from guzzi_flowable.flowable_tree.subscription_result import SubscriptionResult


A = TypeVar("A", contravariant=True)

# when E1 is a supertype of E2 (i.e., E1 > E2, E2 can be assigned to E1), then
#   Flowable[E1] can be assigned to Flowable[E2] (Flowable[E2] > Flowable[E1])
# For example, Flowable[E | Exception] can be assigned to Flowable[E]
#   because (E | Exception) > E
E = TypeVar("E", contravariant=True)


class FlowableNode[S, A, U, E](ABC):
    @abstractmethod
    def discover(self, state: S) -> S: ...

    @abstractmethod
    def assign_virtual_count(self, state: S, virtual_count: int, async_index: int) -> S: ...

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


class SingleChildFlowableNode[S, A, U, V, E](FlowableNode[S, A, V, E], ABC):
    """
    Represents a state monad node with a single child.
    """

    @property
    @abstractmethod
    def p_child(self) -> FlowableNode[S, A, U, E]: ...

    @override
    def discover(self, state: S) -> S:
        return self.p_child.discover(state)

    @override
    def assign_virtual_count(
        self,
        state: S,
        virtual_count: int,
        async_index: int,
    ) -> S:
        return self.p_child.assign_virtual_count(state, virtual_count, async_index)


class TwoChildrenFlowableNode[S, A, L, R, V, E](FlowableNode[S, A, V, E], ABC):
    """
    Represents a state monad node with two children.
    """

    @property
    @abstractmethod
    def p_left(self) -> FlowableNode[S, A, L, E]: ...

    @property
    @abstractmethod
    def p_right(self) -> FlowableNode[S, A, R, E]: ...

    @override
    def discover(
        self,
        state: S,
    ) -> S:
        state = self.p_left.discover(state)
        state = self.p_right.discover(state)
        return state

    @override
    def assign_virtual_count(
        self,
        state: S,
        virtual_count: int,
        async_index: int,
    ) -> S:
        state = self.p_left.assign_virtual_count(state, virtual_count, async_index)
        state = self.p_right.assign_virtual_count(state, virtual_count, async_index)
        return state


class MultiChildrenFlowableNode[S, A, U, V, E](FlowableNode[S, A, V, E], ABC):
    """
    Represents a state monad node with two children.
    """

    @property
    @abstractmethod
    def p_children(self) -> tuple[FlowableNode[S, A, U, E], ...]: ...

    @override
    def discover(
        self,
        state: S,
    ) -> S:
        for child in self.p_children:
            state = child.discover(state)
        return state

    @override
    def assign_virtual_count(
        self,
        state: S,
        virtual_count: int,
        async_index: int,
    ) -> S:
        for child in self.p_children:
            state = child.assign_virtual_count(state, virtual_count, async_index)
        return state
