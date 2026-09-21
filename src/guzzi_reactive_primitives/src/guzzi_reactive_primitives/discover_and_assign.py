from abc import ABC, abstractmethod
from collections.abc import Hashable
from dataclasses import dataclass, replace
from typing import Self, override


class DiscoverAndAssignNode[S](ABC):
    @abstractmethod
    def discover(self, state: S) -> S: ...

    @abstractmethod
    def assign(
        self,
        state: S,
        virtual_count: int,
        async_index: int,
    ) -> S: ...


class FanOutState(ABC):
    @property
    @abstractmethod
    def p_fanout_discover(
        self,
    ) -> dict[Hashable, int]: ...

    @property
    @abstractmethod
    def p_fanout_assign(
        self,
    ) -> dict[Hashable, tuple[int, int]]: ...

    @abstractmethod
    def update_fanout_discover(
        self,
        value: dict[Hashable, int],
    ) -> Self: ...

    @abstractmethod
    def update_fanout_assign(
        self,
        value: dict[Hashable, tuple[int, int]],
    ) -> Self: ...


@dataclass(frozen=True)
class FanOutStateImpl(FanOutState):
    discover: dict[Hashable, int]
    assign: dict[Hashable, tuple[int, int]]

    @property
    @override
    def p_fanout_discover(
        self,
    ) -> dict[Hashable, int]:
        return self.discover

    @property
    @override
    def p_fanout_assign(
        self,
    ) -> dict[Hashable, tuple[int, int]]:
        return self.assign

    @override
    def update_fanout_discover(
        self,
        value: dict[Hashable, int],
    ) -> Self:
        return replace(self, discover=value)

    @override
    def update_fanout_assign(
        self,
        value: dict[Hashable, tuple[int, int]],
    ) -> Self:
        return replace(self, assign=value)


class DefaultNode[S](DiscoverAndAssignNode[S], ABC):
    @property
    @abstractmethod
    def p_child(self) -> DiscoverAndAssignNode[S]: ...

    @override
    def discover(self, state: S) -> S:
        return self.p_child.discover(state)

    @override
    def assign(
        self,
        state: S,
        virtual_count: int,
        async_index: int,
    ) -> S:
        return self.p_child.assign(state, virtual_count, async_index)


class FanOutNode[S: FanOutState](DiscoverAndAssignNode[S], ABC):
    @property
    @abstractmethod
    def p_child(self) -> DiscoverAndAssignNode[S]: ...

    @override
    def discover(self, state: S) -> S:
        # copy dictionary
        n_count_map = dict(state.p_fanout_discover)

        if self not in n_count_map:
            n_count_map[self] = 1
            state = state.update_fanout_discover(
                value=n_count_map,
            )
            state = self.p_child.discover(state)

        else:
            n_count_map[self] += 1
            state = state.update_fanout_discover(
                value=n_count_map,
            )
        # print(state)

        return state

    @override
    def assign(
        self,
        state: S,
        virtual_count: int,
        async_index: int,
    ) -> S:

        n_count_map = dict(state.p_fanout_discover)
        n_assign_map = dict(state.p_fanout_assign)

        n_count_map[self] -= 1

        if self not in n_assign_map:
            n_virtual_count, n_async_index = (virtual_count, async_index)

        else:
            p_virtual_count, p_async_index = n_assign_map[self]
            n_virtual_count = p_virtual_count + virtual_count
            n_async_index = min(p_async_index, async_index)

        n_assign_map[self] = (n_virtual_count, n_async_index)

        state = state.update_fanout_assign(
            value=n_assign_map,
        )

        if n_count_map[self] == 0:
            return self.p_child.assign(state, n_virtual_count, n_async_index)

        else:
            return state

