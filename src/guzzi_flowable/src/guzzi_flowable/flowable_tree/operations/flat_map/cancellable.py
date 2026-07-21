from dataclasses import dataclass

from guzzi_contcert.typing import ContCert

from guzzi_flowable.cancellable import Cancellable
from guzzi_flowable.flowable_tree.operations.flatmap.states import TerminatedStateMixin
from guzzi_flowable.flowable_tree.operations.flatmap.state_transitions import CancelTransition
from guzzi_flowable.flowable_tree.operations.flatmap.shared_memory import FlatMapSharedMemory


@dataclass
class FlatMapCancellable(Cancellable):
    shared: FlatMapSharedMemory

    def cancel(self, certificate: ContCert):
        transition = CancelTransition(
            child=None,  # type: ignore
            certificate=certificate,
        )

        with self.shared.lock:
            transition.child = self.shared.transition
            self.shared.transition = transition

        match state := transition.get_state():
            case TerminatedStateMixin(
                certificates=certificates,
                outer_certificate=outer_certificate,
            ):
                self.shared.upstream_cancellable.cancel((outer_certificate,))

                for id, certificate in certificates.items():
                    self.shared.cancellables[id].cancel((certificate,))

            case _:
                raise Exception(f"Unexpected state {state}.")
