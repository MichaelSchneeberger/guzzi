from abc import ABC, abstractmethod
from typing import Callable, override

from guzzi_flowable.shared_context.state import SharedContextState


class SharedContext[U](ABC):

    @abstractmethod
    def apply(self, state: SharedContextState) -> tuple[SharedContextState, U]:
        ...

    def flat_map[V](self, func: Callable[[U], SharedContext[V]]):
        outer_self = self

        class FlatMapSharedContext(SharedContext[V]):
            @override
            def apply(self, state: SharedContextState) -> tuple[SharedContextState, V]:
                n_state, val = outer_self.apply(state)
                return func(val).apply(n_state)

        return FlatMapSharedContext()

