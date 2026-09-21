from __future__ import annotations
from dataclasses import dataclass
from threading import Lock
from guzzi_contcert.typing import AsyncIndexTranslation, ContCert, ContCertLogger
from guzzi_reactive_primitives.cancellable import Cancellable
from guzzi_single.single_tree.fan_out.task.states import TaskState
from guzzi_single.single_tree.observer import Observer


@dataclass(frozen=False)
class TaskSharedMemory[U, E]:
    contcert_logger: ContCertLogger
    async_translation: AsyncIndexTranslation
    state_lock: Lock
    state: TaskState
    downstream: dict[int, Observer[U, E]]
    upstream_cancellable: Cancellable | None
    cancellation_cert: dict[int, ContCert]
    value : None | U
    exception : None | E
