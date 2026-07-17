from dataclasses import dataclass
from typing import Never, override


from guzzi_contcert.typing import ContCert
from guzzi_scheduler.typing import LoopLikeScheduler, Trampoline

from guzzi_single.single_tree.notifications import init_on_success
from guzzi_single.single_tree.observer import Observer
from guzzi_single.single_tree.node import SingleLeave
from guzzi_single.single_tree.state import State
from guzzi_single.single_tree.subscribe_args import SubscribeArgs


type E = Never


@dataclass(frozen=True)
class GetTrampoline[S: State, A: SubscribeArgs](SingleLeave[S, A, Trampoline, E]):

    @override
    def __str__(self) -> str:
        return "get_trampoline()"

    """ Implement abstract methods from RxSingleNode """

    @override
    def _subscribe(
        self,
        state: S,
        observer: Observer[Trampoline, E],
        args: A,
        trampoline: Trampoline,
        item_scheduler: LoopLikeScheduler,
    ) -> ContCert:
        return observer.notify(
            init_on_success(
                item=trampoline,
                item_scheduler=state.p_item_scheduler,
                trampoline=trampoline,
            )
        )


def init_get_trampoline[S: State, A: SubscribeArgs]() -> GetTrampoline[S, A]:
    return GetTrampoline()
