from dataclasses import dataclass
from typing import override

from guzzi_contcert.typing import ContCert

from guzzi_flowable.cancellable import Cancellable
from guzzi_flowable.flowable_tree.fan_in.merge.shared_memory import MergeSharedMemory
from guzzi_flowable.flowable_tree.fan_in.merge.state_transitions import CancelTransition
from guzzi_flowable.flowable_tree.fan_in.merge.states import CompletedState, ErrorState


@dataclass
class MergeCancellable[U, E](Cancellable):
    shared: MergeSharedMemory[U, E]

    @override
    def cancel(self, certificate: ContCert):
        transition = CancelTransition(
            child=None,   # pyright: ignore[reportArgumentType]
        )

        with self.shared.transition_lock:
            transition.child = self.shared.transition
            self.shared.transition = transition

        match transition.get_state():
            case CompletedState(
                assigned_ids=assigned_ids,
            ):
                for upstream_id, contcert_idx in assigned_ids.items():
                    contcert = self.shared.certs[contcert_idx]
                    self.shared.cancellables[upstream_id].cancel(contcert)

            case ErrorState(msg):
                raise Exception(msg)

