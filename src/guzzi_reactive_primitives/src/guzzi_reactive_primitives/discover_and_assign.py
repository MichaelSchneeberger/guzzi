from abc import ABC, abstractmethod
from collections.abc import Hashable
from dataclasses import dataclass, replace
from typing import Self, override


class DiscoverAndAssignValue(ABC):
    @abstractmethod
    def merge(
        self,
        other: Self,
    ) -> Self: ...


class DiscoverAndAssignNode[S, A: DiscoverAndAssignValue](ABC):
    @abstractmethod
    def discover(self, state: S) -> S: ...

    @abstractmethod
    def assign(
        self,
        state: S,
        value: A,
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
    ) -> dict[Hashable, DiscoverAndAssignValue]: ...

    @abstractmethod
    def update_fanout_discover(
        self,
        value: dict[Hashable, int],
    ) -> Self: ...

    @abstractmethod
    def update_fanout_assign(
        self,
        value: dict[Hashable, DiscoverAndAssignValue],
    ) -> Self: ...


@dataclass(frozen=True)
class FanOutStateImpl(FanOutState):
    discover: dict[Hashable, int]
    assign: dict[Hashable, DiscoverAndAssignValue]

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
    ) -> dict[Hashable, DiscoverAndAssignValue]:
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
        value: dict[Hashable, DiscoverAndAssignValue],
    ) -> Self:
        return replace(self, assign=value)


class LeaveNode[S, A: DiscoverAndAssignValue](DiscoverAndAssignNode[S, A], ABC):
    @override
    def discover(self, state: S) -> S:
        return state

    @override
    def assign(
        self,
        state: S,
        value: DiscoverAndAssignValue,
    ) -> S:
        return state


class OneToOneNode[S, A: DiscoverAndAssignValue](DiscoverAndAssignNode[S, A], ABC):
    @property
    @abstractmethod
    def p_child(self) -> DiscoverAndAssignNode[S, A]: ...

    @override
    def discover(self, state: S) -> S:
        return self.p_child.discover(state)

    @override
    def assign(
        self,
        state: S,
        value: A,
    ) -> S:
        return self.p_child.assign(state=state, value=value)


class FanInNode[S, A: DiscoverAndAssignValue](DiscoverAndAssignNode[S, A], ABC):
    """
    Represents a state monad node with two children.
    """

    @property
    @abstractmethod
    def p_children(self) -> tuple[DiscoverAndAssignNode[S, A], ...]: ...

    @override
    def discover(
        self,
        state: S,
    ) -> S:
        for child in self.p_children:
            state = child.discover(state)
        return state

    @override
    def assign(
        self,
        state: S,
        value: A,
    ) -> S:
        for child in self.p_children:
            state = child.assign(state, value=value)
        return state


class FanOutNode[S: FanOutState, A: DiscoverAndAssignValue](
    DiscoverAndAssignNode[S, A], ABC
):
    @property
    @abstractmethod
    def p_child(self) -> DiscoverAndAssignNode[S, A]: ...

    @property
    @abstractmethod
    def p_key(self) -> Hashable: ...

    @override
    def discover(self, state: S) -> S:
        # copy dictionary
        n_count_map = dict(state.p_fanout_discover)

        if self.p_key not in n_count_map:
            n_count_map[self.p_key] = 1
            state = state.update_fanout_discover(
                value=n_count_map,
            )
            state = self.p_child.discover(state)

        else:
            n_count_map[self.p_key] += 1
            state = state.update_fanout_discover(
                value=n_count_map,
            )

        return state

    @override
    def assign(
        self,
        state: S,
        value: A,
    ) -> S:

        n_count_map = dict(state.p_fanout_discover)
        n_assign_map = dict(state.p_fanout_assign)

        n_count_map[self.p_key] -= 1

        if self.p_key not in n_assign_map:
            n_value = value

        else:
            n_value = n_assign_map[self.p_key].merge(value)

        n_assign_map[self.p_key] = n_value

        state = state.update_fanout_assign(
            value=n_assign_map,
        )

        if n_count_map[self.p_key] == 0:
            return self.p_child.assign(state, value=n_value)

        else:
            return state
