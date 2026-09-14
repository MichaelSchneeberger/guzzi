

from __future__ import annotations
from threading import Lock

from dataclasses import dataclass
from typing import override

from guzzi_contcert import init_async_index_translation
from guzzi_single.single_tree.base_state import BaseState
from guzzi_single.single_tree.fan_out.mutex.mutex import Mutex
from guzzi_single.single_tree.fan_out.mutex.shared_memory import MutexSharedMemory
from guzzi_single.single_tree.fan_out.mutex.states import IdleState
from guzzi_single.single_tree.fan_out.mutex.subscribe_args import MutexSubscribeArgs
from guzzi_single.single_tree.node import SingleChildSingleNode, SingleNode
from guzzi_single.single_tree.observer import Observer
from guzzi_single.single_tree.subscription_result import SubscriptionResult


@dataclass(frozen=True)
class MutexSingleNode[S: BaseState, A: MutexSubscribeArgs, U, E, VU](
    SingleChildSingleNode[S, A, U, U, E, E]
):
    child: SingleNode[S, A, U, E]
    mutex: Mutex
    initial: VU
    async_index: int

    @override
    def subscribe(
        self,
        state: S,
        observer: Observer[U, E],
        args: A,
    ) -> tuple[S, SubscriptionResult]:

        source_async_index = args.p_async_index + 2

        if self.mutex not in args.p_mutexes:
            shared = MutexSharedMemory(
                async_index=self.async_index,
                error_logger=state.p_error_logger,
                contcert_logger=state.p_contcert_logger,
                async_translation=init_async_index_translation(
                    virtual_count=1,
                    async_index=source_async_index,
                ),
                counter=1,
                counter_lock=Lock(),
                state=IdleState(),
                state_lock=Lock(),
                subscriptions={},
                cancellation_cert={},
                value=self.initial,
            )
            n_args = args.update_mutexes(
                mutexes=args.p_mutexes | {self.mutex: shared}
            )
        else:
            n_args = args

        return self.child.subscribe(
            state=state,
            observer=observer,
            args=n_args,
        )

    @property
    @override
    def p_child(self) -> SingleNode[S, A, U, E]:
        return self.child

