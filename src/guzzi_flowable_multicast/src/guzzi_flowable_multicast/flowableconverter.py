from abc import ABC, abstractmethod
from collections.abc import Iterable
from typing import Never

from guzzi_reactive_primitives.typing import MergeMixin

from guzzi_flowable.typing import FlowableNode


class FlowableConverter[S, A: MergeMixin, U, E](ABC):
    @abstractmethod
    def to_flowable(self) -> Iterable[FlowableNode[S, A, U, E]]: ...

    @abstractmethod
    @classmethod
    def from_flowable(cls, flowables: Iterable[FlowableNode[S, A, U, E]]) -> FlowableConverter[S, A, U, E]: ...

    @abstractmethod
    @classmethod
    def n_flowables(cls) -> int: ...


class EmptyFlowableConverter[S, A: MergeMixin](FlowableConverter[S, A, None, Never]):
    def to_flowable(self) -> Iterable[FlowableNode[S, A, None, Never]]:
        return []

    @classmethod
    def from_flowable(cls, flowables: Iterable[FlowableNode[S, A, None, Never]]) -> FlowableConverter[S, A, None, Never]:
        return EmptyFlowableConverter()

    @classmethod
    def n_flowables(cls) -> int: 
        return 0
