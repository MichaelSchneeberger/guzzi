from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TypeVar

from guzzi_reactive_primitives.subscription_result import SubscriptionResult

from guzzi_multicast.multicast_tree.observer import Observer


A = TypeVar("A", contravariant=True)

# when E1 is a supertype of E2 (i.e., E1 > E2, E2 can be assigned to E1), then
#   Flowable[E1] can be assigned to Flowable[E2] (Flowable[E2] > Flowable[E1])
# For example, Flowable[E | Exception] can be assigned to Flowable[E]
#   because (E | Exception) > E
E = TypeVar("E", contravariant=True)


class MulticastNode[S, A, U, R, E](ABC):
    @abstractmethod
    def get_lift_index(self) -> int: ...

    @abstractmethod
    def unsafe_subscribe(
        self,
        state: S,
        observer: Observer[U, R, E],
        args: A,
    ) -> tuple[S, SubscriptionResult]:
        """
        state: object that is passed through the entire tree structure
        """
