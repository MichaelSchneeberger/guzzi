from dataclasses import dataclass

from guzzi_contcert.typing import ContCert

from guzzi_reactive_primitives.cancellable import Cancellable
from guzzi_flowable.flowable_tree.operations.concatmap.state_transitions import CancelTransition
from guzzi_flowable.flowable_tree.operations.concatmap.shared_memory import ConcatMapSharedMemory
from guzzi_flowable.flowable_tree.operations.concatmap.states import CancelledState


@dataclass
class ConcatMapCancellable(Cancellable):
    shared: ConcatMapSharedMemory

    def cancel(self, certificate: ContCert):
        transition = CancelTransition(
            child=None,  # type: ignore
            certificate=certificate,
        )

        with self.shared.lock:
            transition.child = self.shared.transition
            self.shared.transition = transition

        match transition:
            case CancelledState(cancellable=cancellable):
                cancellable.cancel((certificate,))
