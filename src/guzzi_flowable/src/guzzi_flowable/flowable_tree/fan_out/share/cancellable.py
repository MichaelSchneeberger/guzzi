from dataclasses import dataclass
from typing import override

import guzzi_contcert as gc
from guzzi_contcert.typing import ContCert

from guzzi_flowable.cancellable import Cancellable
from guzzi_flowable.flowable_tree.fan_out.share.shared_memory import ShareSharedMemory
from guzzi_flowable.flowable_tree.fan_out.share.state_transitions import CancelTransition
from guzzi_flowable.flowable_tree.fan_out.share.states import ActiveState, CompletedState, ErrorState


@dataclass
class ShareCancellation[U, E](Cancellable):
    id: int
    shared: ShareSharedMemory[U, E]

    @override
    def cancel(self, certificate: ContCert):
        transition = CancelTransition(
            child=None,  # pyright: ignore[reportArgumentType]
            id=self.id,
        )

        with self.shared.transition_lock:
            transition.child = self.shared.transition
            self.shared.transition = transition

            match prev_state := transition.child.get_state():
                case ActiveState():
                    index = prev_state.buffer_map.mapping[self.id]
                    if index == prev_state.buffer_map.next_index:
                        with self.shared.cert_lock:
                            self.shared.cert = gc.merge(
                                (self.shared.cert, certificate),
                                lambda_trace_logger=self.shared.lambda_trace_logger,
                            )
                case _:
                    raise Exception()


        match p_state := transition.get_state():
            case ActiveState():
                pass

            case CompletedState():
                return self.shared.cancellable.cancel(self.shared.cert)

            case ErrorState(msg):
                raise Exception(msg)

