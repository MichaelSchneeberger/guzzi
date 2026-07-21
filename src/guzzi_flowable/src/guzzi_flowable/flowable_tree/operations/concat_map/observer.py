from __future__ import annotations

from dataclasses import dataclass
from typing import Callable

from donotation import do

from guzzi_contcert.typing import ContCert, Trampoline
import guzzi_single as gs
from guzzi_single.typing import Observer as SingleObserver

from guzzi_flowable.flowable_tree.subscribe import subscribe_single_sink
from guzzi_flowable.flowable_tree.base_subscribe_args import init_subscribe_args
from guzzi_flowable.state import init_state
from guzzi_flowable.flowable_tree.node import FlowableNode
from guzzi_flowable.flowable_tree.observer import Observer
from guzzi_flowable.flowable_tree.operations.concatmap.shared_memory import ConcatMapSharedMemory
from guzzi_flowable.flowable_tree.operations.concatmap.states import CancelledState
from guzzi_flowable.flowable_tree.operations.concatmap.state_transitions import UpdateCancellableTransition
from guzzi_flowable.flowable_tree.operations.concatmap.innerobserver import ConcatMapInnerObserver


@dataclass
class ConcatMapObserver[U](Observer[U]):
    downstream: Observer
    func: Callable[[U], FlowableNode[S, U]]
    scheduler: Scheduler
    shared: ConcatMapSharedMemory
    virtual_count: int

    @do()
    def _on_next(self, item: U, handler: DeferredHandler | None):
        # print('apply func')

        flowable = self.func(item)

        trampoline = yield from guzzi_single.get_trampoline()

        try:
            state = init_state(
                subscription_trampoline=trampoline,
            )

            sink = ConcatMapInnerObserver(
                downstream=self.downstream,
                upstream=handler,
                shared=self.shared,
            )

            state, result = subscribe_single_sink(
                source=flowable,
                args=init_subscribe_args(
                    observer=sink,
                    virtual_count=self.virtual_count,
                    scheduler=self.scheduler,
                ),
                state=state,
            )

        except Exception as exception:
            return self.downstream.on_error(exception)

        transition = UpdateCancellableTransition(
            child=None,  # type: ignore
            cancellable=result.cancellable,
        )

        with self.shared.lock:
            transition.child = self.shared.transition
            self.shared.transition = transition

        match transition.get_state():
            case CancelledState(certificate=certificate, cancellable=cancellable):
                cancellable.cancel(certificate)

        return gs.from_(result.certificate)

    def on_next(self, trampoline: Trampoline, item: U, observer: SingleObserver[None]):
        def on_next_subscription(_, handler: DeferredHandler):
            return self._on_next(item, handler)

        return gs.defer(on_next_subscription)

    def on_next_and_complete(self, item: U):
        return self._on_next(item, None)

    def on_completed(self):
        return self.downstream.on_completed()

    def on_error(
        self, exception: Exception
    ):
        return self.downstream.on_error(exception)
