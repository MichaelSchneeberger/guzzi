
from dataclasses import dataclass
from typing import Never, override

from guzzi_contcert.typing import ContCert
from guzzi_scheduler.typing import LoopLikeScheduler, Scheduler, Trampoline

from guzzi_single.single_tree.notifications import init_on_success
from guzzi_single.single_tree.observer import Observer
from guzzi_single.single_tree.node import SingleLeave
from guzzi_single.single_tree.base_state import BaseState
from guzzi_single.single_tree.base_subscribe_args import BaseSubscribeArgs


type E = Never

@dataclass(frozen=True)
class GetDefaultScheduler[S: BaseState, A: BaseSubscribeArgs](SingleLeave[S, A, Scheduler, E]):
    @override
    def __str__(self) -> str:
        return 'get_trampoline()'

    """ Implement abstract methods from SingleLeave """

    @override
    def _subscribe(
        self,
        state: S,
        observer: Observer[Scheduler, E],
        args: A,
        trampoline: Trampoline,
        item_scheduler: LoopLikeScheduler,
    ) -> ContCert:
        return observer.notify(
            init_on_success(
                item=state.p_default_scheduler,
                item_scheduler=state.p_item_scheduler, 
                trampoline=trampoline,
            )
        )


def init_get_default_scheduler[S: BaseState, A: BaseSubscribeArgs]() -> GetDefaultScheduler[S, A]:
    return GetDefaultScheduler()
