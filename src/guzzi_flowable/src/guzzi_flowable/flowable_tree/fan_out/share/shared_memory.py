from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from logging import Logger
from threading import Lock

from guzzi_contcert.typing import ContCert, ContCertLogger
from guzzi_flowable.flowable_tree.request_observer import RequestObserver
from guzzi_reactive_primitives.cancellable import Cancellable
from guzzi_flowable.flowable_tree.fan_out.share.state_machine import ShareState


@dataclass(frozen=False)
class ShareSharedMemory[U, E]:
    virtual_count_partition: dict[int, int]
    total_virtual_count: int
    async_index: int
    upstream: RequestObserver
    cancellable: Cancellable

    # the lock handles access to both state and cert
    state_lock: Lock
    state: ShareState
    cert: ContCert

    buffer_lock: Lock
    first_index: int
    buffer: deque[U]

    # lambda_trace_logger: Logger
    contcert_logger: ContCertLogger

