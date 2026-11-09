from dataclasses import dataclass
from typing import override

from guzzi_contcert.typing import ContCert

from guzzi_reactive_primitives.typing import ItemScheduler
from guzzi_reactive_primitives.cancellable import Cancellable

from guzzi_flowable.flowable_tree.operations.flat_map.shared_memory import (
    FlatMapSharedMemory,
)
from guzzi_flowable.flowable_tree.operations.flat_map.state_machine import (
    CompletedState,
    cancel_transition,
)


@dataclass
class FlatMapCancellable[U, E](Cancellable):
    shared: FlatMapSharedMemory[U, E]

    @override
    def cancel(self, certificate: ContCert, item_scheduler: ItemScheduler):
        with self.shared.state_lock:
            n_state = cancel_transition(state=self.shared.state)
            self.shared.state = n_state

        match n_state:
            case CompletedState(
                assigned_ids=assigned_ids,
            ):
                for upstream_id, contcert_idx in assigned_ids.items():
                    contcert = self.shared.certs[contcert_idx]
                    self.shared.cancellables[upstream_id].cancel(
                        contcert, item_scheduler
                    )

            case _:
                raise Exception(f"Unexpected state {n_state}.")
