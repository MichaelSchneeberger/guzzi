
from __future__ import annotations

from dataclasses import dataclass
from typing import override

from guzzi_reactive_primitives.typing import BaseState, ItemScheduler

from guzzi_contcert.abc import ContCert
from guzzi_single.single_tree.fan_out.mutex.mutex import Mutex
from guzzi_single.single_tree.fan_out.mutex.subscribe_args import MutexSubscribeArgs
from guzzi_single.single_tree.node import SingleLeave
from guzzi_single.single_tree.notifications import init_on_success
from guzzi_single.single_tree.observer import Observer


@dataclass(frozen=True)
class GetValueSingleNode[S: BaseState, A: MutexSubscribeArgs, VU](
    SingleLeave[S, A, None, None]
):
    mutex: Mutex

    @override
    def _subscribe(
        self,
        state: S,
        observer: Observer[None, None],
        args: A,
        item_scheduler: ItemScheduler,
    ) -> ContCert:

        value = None
        if self.mutex not in args.p_mutexes:
            state.p_error_logger.error(f"SetValue: Mutex {self.mutex} not registered")

        else:
            shared = args.p_mutexes[self.mutex]

            with shared.counter_lock:
                value = shared.value

        return observer.notify(init_on_success(
            item=value,
            item_scheduler=item_scheduler,
        ))
