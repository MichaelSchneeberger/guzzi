from __future__ import annotations

from dataclasses import dataclass
from typing import override

from guzzi_common.error_trace import capture_error_trace
from guzzi_reactive_primitives.abc import DiscoverAndAssignValue, LeaveNode


from guzzi_single.errors import UnexpectedError
from guzzi_reactive_primitives.base_state import BaseState
from guzzi_single.single_tree.node import SingleChildSingleNode, SingleNode
from guzzi_single.single_tree.observer import Observer
from guzzi_single.single_tree.sources.from_error import init_from_error
from guzzi_single.single_tree.sources.from_value import init_from_value
from guzzi_reactive_primitives.subscription_result import SubscriptionResult

from abc import ABC, abstractmethod
from dataclasses import replace
from typing import Self

from guzzi_reactive_primitives.base_subscribe_args import BaseSubscribeArgs


class ArgCounterSubscribeArgs(DiscoverAndAssignValue, ABC):
    @property
    @abstractmethod
    def p_arg_count(
        self,
    ) -> int: ...

    @abstractmethod
    def update_arg_count(
        self,
        arg_count: int,
    ) -> Self: ...


@dataclass(frozen=True)
class ArgCounterSubscribeArgsImpl(ArgCounterSubscribeArgs):
    arg_count: int

    @property
    @override
    def p_arg_count(
        self,
    ) -> int:
        return self.arg_count

    @override
    def update_arg_count(
        self,
        arg_count: int,
    ) -> Self:
        return replace(self, arg_count=arg_count)

    @override
    def merge(  # pyright: ignore[reportIncompatibleMethodOverride]
        self,
        other: Self,
    ) -> Self:
        return self.update_arg_count(
            arg_count=max(self.arg_count, other.p_arg_count),
        )


class ArgCounterCompositeSubscribeArgs(BaseSubscribeArgs, ArgCounterSubscribeArgs, ABC):
    pass


@dataclass
class ArgCounterSharedMemory:
    counter_value: int | None


@dataclass(frozen=True)
class IncreaseArgCountSingleNode[
    S: BaseState,
    A: ArgCounterCompositeSubscribeArgs,
    U,
    E,
](SingleChildSingleNode[S, A, U, U, E, E]):
    child: SingleNode[S, A, U, E]
    shared: ArgCounterSharedMemory

    @override
    def subscribe(
        self,
        state: S,
        observer: Observer[U, E],
        args: A,
    ) -> tuple[S, SubscriptionResult]:
        self.shared.counter_value = args.p_arg_count
        n_args = args.update_arg_count(self.shared.counter_value + 1)
        return self.child.subscribe(state, observer, n_args)

    @property
    @override
    def p_child(self) -> SingleNode[S, A, U, E]:
        return self.child


@dataclass(frozen=True)
class GetArgCountSingleNode[S: BaseState, A: ArgCounterCompositeSubscribeArgs](
    SingleNode[S, A, int, UnexpectedError],
    LeaveNode[S, A],
):
    shared: ArgCounterSharedMemory

    @override
    def subscribe(
        self,
        state: S,
        observer: Observer[int, UnexpectedError],
        args: A,
    ) -> tuple[S, SubscriptionResult]:
        match self.shared.counter_value:
            case int() as item:
                source = init_from_value[S, A](item)

            case _:
                error_msg = "Arg count was not written to shared memory."
                error = capture_error_trace(msg=error_msg)
                state.p_error_logger.error(msg=error.format())

                source = init_from_error[S, A, int](UnexpectedError(error_msg))
                # item = args.p_arg_count

        return source.subscribe(state, observer, args)
