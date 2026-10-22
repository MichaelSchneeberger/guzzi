from dataclasses import dataclass
from typing import override

from guzzi_reactive_primitives.typing import ItemScheduler

from guzzi_single.single_tree.notifications import init_on_error
from guzzi_single.single_tree.observer import Observer
from guzzi_single.single_tree.base_state import BaseState
from guzzi_single.single_tree.node import SingleLeave
from guzzi_single.single_tree.base_subscribe_args import BaseSubscribeArgs


@dataclass(frozen=True)
class FromError[S: BaseState, A: BaseSubscribeArgs, U, E](
    SingleLeave[S, A, U, E],
):
    error: E

    @override
    def __str__(self) -> str:
        return f"from_error({self.error})"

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
            init_on_error(
                self.error,
                item_scheduler=item_scheduler,
            )
        )


class init_from_error[S: BaseState, A: BaseSubscribeArgs, U]:
    def __new__[E](
        cls,
        error: E,
    ) -> FromError[S, A, U, E]:
        return FromError(
            error=error,
        )
