from dataclasses import dataclass
from typing import override

from guzzi_contcert.typing import ContCert

from guzzi_flowable.cancellable import Cancellable
from guzzi_flowable.flowable_tree.fan_in.zip.shared_memory import ZipSharedMemory
from guzzi_flowable.flowable_tree.fan_in.zip.states import CompletedState, ErrorState
from guzzi_flowable.flowable_tree.fan_in.zip.state_transitions import CancelTransition


@dataclass
class ZipCancellable[U, V, E](Cancellable):
    cancellables: tuple[Cancellable, ...]
    shared: ZipSharedMemory[U, V, E]

    @override
    def cancel(self, certificate: ContCert):
        transition = CancelTransition(
            child=None,  # pyright: ignore[reportArgumentType]
        )

        with self.shared.transition_lock:
            transition.child = self.shared.transition
            self.shared.transition = transition

        match transition.get_state():
            case CompletedState(
                assigned_ids=assigned_ids,
            ):
                certs = self.shared.certs + [certificate]
                for upstream_id, contcert_idx in assigned_ids.items():
                    self.cancellables[upstream_id].cancel(certs[contcert_idx])

            case ErrorState(msg):
                raise Exception(msg)
