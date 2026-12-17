from dataclasses import dataclass
from typing import override

from guzzi_common.abc import ErrorTrace
from guzzi_contcert import merge
from guzzi_contcert.typing import ContCert
from guzzi_reactive_primitives.typing import ItemScheduler
from guzzi_reactive_primitives.cancellable import Cancellable

from guzzi_flowable.flowable_tree.fan_out.share.shared_memory import ShareSharedMemory
from guzzi_flowable.flowable_tree.fan_out.share.state_machine import (
    ActiveState,
    CompletedState,
    UnexpectedState,
    cancel_transition,
)


@dataclass
class ShareCancellation[U, E](Cancellable):
    id: int
    shared: ShareSharedMemory[U, E]

    @override
    def cancel(self, certificate: ContCert, item_scheduler: ItemScheduler):

        with self.shared.state_lock:
            n_state = cancel_transition(
                state=self.shared.state,
                id=self.id,
            )
            self.shared.state = n_state

            match n_state:
                case ActiveState():
                    index = n_state.buffer_map.mapping[self.id]
                    if index == n_state.buffer_map.next_index:
                        # with self.shared.cert_lock:
                        match merge(
                            (self.shared.cert, certificate),
                        ):
                            case ContCert() as cert:
                                pass

                            case ErrorTrace() as error:
                                cert = self.shared.contcert_logger.error(
                                    msg=error.format(),
                                    virtual_count=self.shared.total_virtual_count,
                                    async_index=self.shared.async_index,
                                )

                        self.shared.cert = cert

                case _:
                    pass

        match n_state:
            case ActiveState():
                pass

            case CompletedState():
                return self.shared.cancellable.cancel(self.shared.cert, item_scheduler)

            case UnexpectedState(msg):
                pass
