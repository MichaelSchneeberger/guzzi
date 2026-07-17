from dataclasses import dataclass, field
from typing import Never, override

from guzzi_lambdatrace.typing import LambdaStackSummary

from guzzi_scheduler.typing import LoopLikeScheduler, Trampoline

from guzzi_single.utils import capture_lambda_trace
from guzzi_single.single_tree.notifications import init_on_success
from guzzi_single.single_tree.observer import Observer
from guzzi_single.single_tree.state import State
from guzzi_single.single_tree.node import SingleLeave
from guzzi_single.single_tree.subscribe_args import SubscribeArgs


type E = Never


@dataclass(frozen=True)
class FromValue[S: State, A: SubscribeArgs, U](SingleLeave[S, A, U, E]):
    value: U
    # stack: LambdaStackSummary = field(repr=False)

    @override
    def __str__(self) -> str:
        return f"from_value({self.value})"

    # """ Implement abstract methods from RxSingleNode """
    #
    # @override
    # def traverse(self, state: S) -> tuple[S, int]:
    #     return state, 0

    """ Implement abstract methods from RxSingleLeave """

    @override
    def _subscribe(
        self,
        state: S,
        observer: Observer[U, E],
        args: A,
        trampoline: Trampoline,
        item_scheduler: LoopLikeScheduler,
    ):
        return observer.notify(
            init_on_success(
                self.value,
                trampoline=trampoline,
                item_scheduler=item_scheduler,
            )
        )

    # @property
    # @override
    # def p_stack(self) -> LambdaStackSummary:
    #     return self.stack


class init_from_value[S: State, A: SubscribeArgs]:
    def __new__[U](
        cls,
        value: U,
        # stack: LambdaStackSummary,
    ) -> FromValue[S, A, U]:
        return FromValue(
            value=value,
            # stack=capture_lambda_trace(
            #     stack=stack,
            # ),
        )
