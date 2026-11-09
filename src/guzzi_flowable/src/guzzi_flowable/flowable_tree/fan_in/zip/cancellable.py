from dataclasses import dataclass
from typing import override

from guzzi_reactive_primitives.typing import ItemScheduler

from guzzi_contcert.typing import ContCert

from guzzi_reactive_primitives.cancellable import Cancellable
from guzzi_flowable.flowable_tree.fan_in.zip.shared_memory import ZipSharedMemory
from guzzi_flowable.flowable_tree.fan_in.zip.state_machine import CompletedState, UnexpectedState, cancel_transition


@dataclass
class ZipCancellable[U, V, E](Cancellable):
    cancellables: tuple[Cancellable, ...]
    shared: ZipSharedMemory[U, V, E]

    @override
    def cancel(self, certificate: ContCert, item_scheduler: ItemScheduler):
        with self.shared.state_lock:
            n_state = cancel_transition(state=self.shared.state)
            self.shared.state = n_state

        match n_state:
            case CompletedState(
                assigned_ids=assigned_ids,
            ):
                certs = self.shared.certs + [certificate]
                for upstream_id, contcert_idx in assigned_ids.items():
                    self.cancellables[upstream_id].cancel(certs[contcert_idx], item_scheduler)

            case UnexpectedState(msg):
                raise Exception(msg)
