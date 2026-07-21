from __future__ import annotations

from dataclasses import dataclass

from guzzi_single.typing import (
    DeferredHandler,
    Single,
    ContCert,
    Trampoline,
)
import guzzi_single as gs
from guzzi_single.typing import (
    DeferredHandler,
    Single,
    ContCert,
    Trampoline,
)

from guzzi_flowable.flowable_tree.observer import Observer
from guzzi_flowable.flowable_tree.operations.flatmap.states import (
    CancelledStopRequestState,
    KeepWaitingState,
    AwaitOnNextState,
    FlatMapState,
    OnCompletedState,
    OnErrorState,
    OnNextAndCompleteState,
    OnNextState,
    HasTerminatedState,
    StopContinuationStateMixin,
)
from guzzi_flowable.flowable_tree.operations.flatmap.state_transitions import (
    RequestTransition,
    ToStateTransition,
    OnCompletedTransition,
    OnErrorTransition,
    OnNextTransition,
    OnNextAndCompleteTransition,
)
from guzzi_flowable.flowable_tree.operations.flatmap.shared_memory import FlatMapSharedMemory


@dataclass
class FlatMapInnerObserver[V](Observer[V]):
    shared: FlatMapSharedMemory
    id: int

    @do()
    def _on_next(self, state: FlatMapState):
        match state:
            case OnNextState(
                value=value,
                observer=observer,
            ):
                _ = yield from self.shared.downstream.on_next(value)

                if observer is None:
                    certificate = None

                else:
                    certificate, *_ = yield from guzzi_single.from_(None).connect(
                        (observer,)
                    )

                transition = RequestTransition(
                    child=None,  # type: ignore
                    id=self.id,
                    certificate=certificate,
                )

                with self.shared.lock:
                    transition.child = self.shared.transition
                    state = transition.get_state()
                    self.shared.transition = ToStateTransition(state=state)

                match state:
                    case CancelledStopRequestState(
                        certificates=certificates, 
                        certificate=certificate,
                    ):
                        self.shared.cancellables[self.id].cancel(certificates[self.id])
                        
                        return gs.from_(certificate)
                    
                    case _:
                        pass

                # help pyright to infer correct type
                continuation: Single[ContCert] = self._on_next(state)

                return continuation

            case KeepWaitingState(certificate=certificate):
                return gs.from_(certificate)

            case AwaitOnNextState(certificate=certificate):
                return gs.from_(certificate)

            case OnNextAndCompleteState(value=value):
                return self.shared.downstream.on_next_and_complete(value)

            case HasTerminatedState(certificate=certificate):
                return gs.from_(certificate)

            case _:
                raise Exception(f"Unexpected state {state}.")

    @do()
    def on_next(self, value: V):
        # print(f'on_next({value}), id={self.id}')

        # wait for upstream observer before continuing to simplify concurrency
        def on_next_subscription(_: Trampoline, handler: DeferredHandler):
            transition = OnNextTransition(
                child=None,  # type: ignore
                id=self.id,
                value=value,
                observer=handler,
            )

            with self.shared.lock:
                transition.child = self.shared.transition
                self.shared.transition = transition

            state = transition.get_state()
            certificate = self._on_next(state)
            return certificate

        return gs.defer(on_next_subscription)

    @do()
    def on_next_and_complete(self, value: V):
        # print(f'on_next_and_complete({value}), id={self.id}')

        transition = OnNextAndCompleteTransition(
            child=None,  # type: ignore
            id=self.id,
            value=value,
        )

        with self.shared.lock:
            transition.child = self.shared.transition
            self.shared.transition = transition

        state = transition.get_state()
        return self._on_next(state)

    def on_completed(self):
        transition = OnCompletedTransition(
            child=None,  # type: ignore
            id=self.id,
        )

        with self.shared.lock:
            transition.child = self.shared.transition
            self.shared.transition = transition

        match state := transition.get_state():
            case OnCompletedState():
                return self.shared.downstream.on_completed()

            case StopContinuationStateMixin(certificate=certificate):
                return gs.from_(certificate)

            case _:
                raise Exception(f"Unexpected state {state}.")

    def on_error(self, exception: Exception):
        # print(f'on_error({exception}), id={self.id}')

        transition = OnErrorTransition(
            id=self.id,
            child=None,  # type: ignore
            exception=exception,
        )

        with self.shared.lock:
            transition.child = self.shared.transition
            self.shared.transition = transition

        match state := transition.get_state():
            case OnErrorState(
                exception=exception,
                certificates=certificates,
                outer_certificate=outer_certificate,
            ):
                for id, certificate in certificates.items():
                    self.shared.cancellables[id].cancel(certificate)

                self.shared.upstream_cancellable.cancel(outer_certificate)
        
                return self.shared.downstream.on_error(exception)

            case HasTerminatedState(certificate=certificate):
                return gs.from_(certificate)

            case _:
                raise Exception(f"Unexpected state {state}.")
