from dataclasses import dataclass
from typing import override

from guzzi_contcert.typing import ContCert

from guzzi_flowable.cancellable import Cancellable
from guzzi_flowable.flowable_tree.fan_out.share.shared_memory import ShareSharedMemory


@dataclass
class ShareCancellation[U, E](Cancellable):
    id: int
    shared: ShareSharedMemory[U, E]

    @override
    def cancel(self, certificate: ContCert):
        # todo: implement cancel transition
        pass
