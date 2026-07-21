from __future__ import annotations

from dataclasses import dataclass

from donotation import do

import guzzi_single as gs
from guzzi_single.typing import (
    Single,
    DeferredHandler,
    ContCert,
)

from guzzi_flowable.flowable_tree.observer import Observer
from guzzi_flowable.flowable_tree.operations.concatmap.states import ActiveState, CancelledState
from guzzi_flowable.flowable_tree.operations.concatmap.state_transitions import (
    ToStateTransition,
    UpdateCancellableTransition,
)
from guzzi_flowable.flowable_tree.operations.concatmap.shared_memory import ConcatMapSharedMemory


@dataclass
class ConcatMapInnerObserver[V](Observer[V]):
    downstream: Observer
    upstream: DeferredHandler | None
    shared: ConcatMapSharedMemory

    def on_next(self, value: V) -> Single[None]:
        return self.downstream.on_next(value)

    @do()
    def on_next_and_complete(self, value: V):
        yield from self.downstream.on_next(value)
        match result := self.on_completed():
            case ContCert():
                return gs.from_(result)
            
            case _:
                return result

    @do()
    def on_completed(self):
        transition = UpdateCancellableTransition(
            child=None,  # type: ignore
            cancellable=self.shared.upstream_cancellable,
        )

        with self.shared.lock:
            transition.child = self.shared.transition
            state = transition.get_state()
            self.shared.transition = ToStateTransition(state=state)

        match state:
            case ActiveState():
                match self.upstream:
                    case None:
                        return self.downstream.on_completed()

                    case DeferredHandler():
                        return (
                            gs.from_(None)
                            .connect((self.upstream,))
                            .map(lambda c: c[0])
                        )

            case CancelledState(certificate=certificate):
                return gs.from_(certificate)
                # return certificate

            case _:
                raise Exception(f"Unexpected state {state}.")

    def on_error(self, exception: Exception):
        return self.downstream.on_error(exception)
