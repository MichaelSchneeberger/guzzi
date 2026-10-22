
from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, override

from guzzi_single.single.single import Single
from guzzi_single.single_tree.fan_out.mutex.mutex import Mutex
from guzzi_single.single_tree.fan_out.mutex.single_mutex import MutexSingleNode
from guzzi_single.single_tree.operations.flat_map import init_flat_map
from guzzi_single.single_tree.base_state import BaseState
from guzzi_single.single_tree.base_subscribe_args import BaseSubscribeArgs


@dataclass(frozen=True)
class MutexSingle[S: BaseState, A: BaseSubscribeArgs, U, E, VU](Single[S, A, U, E]):
    mutex: Mutex
    initial: VU
    async_index: int

    @override
    def flat_map[V, E1](
        self,
        func: Callable[[U], Single[S, A, V, E1]],
    ):
        child = init_flat_map(
            child=self.child, 
            func=func, 
            index=1,
        )

        child = MutexSingleNode(
            child=child,
            mutex=self.mutex,
            initial=self.initial,
            async_index=self.async_index,
        )

        return self.copy(
            child=child,
        )


