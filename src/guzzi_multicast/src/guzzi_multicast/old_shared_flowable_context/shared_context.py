from abc import ABC, abstractmethod
from typing import Callable, override

from guzzi_reactive_primitives.typing import MergeMixin

from guzzi_flowable.flowable_tree.node import FlowableNode
from guzzi_multicast.shared_context.state import SharedContextState


class SharedContext[S, A: MergeMixin, U, E](ABC):
    @abstractmethod
    def apply(
        self, state: SharedContextState
    ) -> tuple[SharedContextState, FlowableNode[S, A, U, E]]: ...

    def flat_map[V](
        self, func: Callable[[FlowableNode[S, A, U, E]], SharedContext[S, A, V, E]]
    ):
        outer_self = self

        class FlatMapSharedContext(SharedContext[S, A, V, E]):
            @override
            def apply(self, state: SharedContextState):
                n_state, val = outer_self.apply(state)
                return func(val).apply(n_state)

        return FlatMapSharedContext()


# class SharedContext[S, A: MergeMixin, U, E](ABC):
#     @abstractmethod
#     def apply(
#         self, state: SharedContextState
#     ) -> tuple[SharedContextState, FlowableNode[S, A, U, E]]: ...
#
#     def flat_map[V](
#         self, func: Callable[[FlowableNode[S, A, U, E]], SharedContext[S, A, V, E]]
#     ):
#         outer_self = self
#
#         class FlatMapSharedContext(SharedContext[S, A, V, E]):
#             @override
#             def apply(self, state: SharedContextState):
#                 n_state, val = outer_self.apply(state)
#                 return func(val).apply(n_state)
#
#         return FlatMapSharedContext()
#
