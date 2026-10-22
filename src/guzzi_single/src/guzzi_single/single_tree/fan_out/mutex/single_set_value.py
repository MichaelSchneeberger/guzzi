from __future__ import annotations

from dataclasses import dataclass
from typing import override

from guzzi_reactive_primitives.typing import ItemScheduler

from guzzi_contcert.abc import ContCert
from guzzi_scheduler.typing import LoopLikeScheduler, Trampoline
from guzzi_single.single_tree.base_state import BaseState
from guzzi_single.single_tree.fan_out.mutex.mutex import Mutex
from guzzi_single.single_tree.fan_out.mutex.subscribe_args import MutexSubscribeArgs
from guzzi_single.single_tree.node import SingleLeave
from guzzi_single.single_tree.notifications import init_on_success
from guzzi_single.single_tree.observer import Observer


@dataclass(frozen=True)
class SetValueSingleNode[S: BaseState, A: MutexSubscribeArgs, VU](
    SingleLeave[S, A, None, None]
):
    mutex: Mutex
    value: VU

    @override
    def _subscribe(
        self,
        state: S,
        observer: Observer[None, None],
        args: A,
        # trampoline: Trampoline,
        item_scheduler: ItemScheduler,
    ) -> ContCert:

        if self.mutex not in args.p_mutexes:
            state.p_error_logger.error(f"SetValue: Mutex {self.mutex} not registered")

        else:
            shared = args.p_mutexes[self.mutex]

            with shared.counter_lock:
                # id = shared.counter
                # if id == self.mutex.id:
                shared.value = self.value

        return observer.notify(init_on_success(
            # item=self.value,
            item=None,
            # trampoline=trampoline,
            item_scheduler=item_scheduler,
        ))
