from dataclasses import dataclass
from typing import Never, override

from guzzi_reactive_primitives.typing import ItemScheduler

from guzzi_lambdatrace.typing import LambdaTraceError
from guzzi_single.single_tree.notifications import init_on_success
from guzzi_single.single_tree.observer import Observer
from guzzi_single.single_tree.base_state import BaseState
from guzzi_single.single_tree.node import SingleLeave
from guzzi_single.single_tree.base_subscribe_args import BaseSubscribeArgs


# type E = Never
type E = LambdaTraceError


@dataclass(frozen=True)
class FromValue[S: BaseState, A: BaseSubscribeArgs, U](
    SingleLeave[S, A, U, E],
):
    value: U

    @override
    def __str__(self) -> str:
        return f"from_value({self.value})"

    """ Implement abstract methods from SingleLeave """

    @override
    def _subscribe(
        self,
        state: S,
        observer: Observer[U, E],
        args: A,
        item_scheduler: ItemScheduler,
    ):
        return observer.notify(
            init_on_success(
                self.value,
                item_scheduler=item_scheduler,
            )
        )


class init_from_value[S: BaseState, A: BaseSubscribeArgs]:
    def __new__[U](
        cls,
        value: U,
    ) -> FromValue[S, A, U]:
        return FromValue(
            value=value,
        )
