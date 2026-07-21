from dataclasses import dataclass
from typing import override

from guzzi_contcert.typing import ContCert

from guzzi_flowable.cancellable import Cancellable
from guzzi_flowable.flowable_tree.fan_out.async_share.shared_memory import AsyncShareSharedMemory


@dataclass
class AsyncShareCancellable[U, E](Cancellable):
    id: int
    shared: AsyncShareSharedMemory[U, E]

    @override
    def cancel(self, certificate: ContCert):
        # todo: implement cancel transition
        pass
