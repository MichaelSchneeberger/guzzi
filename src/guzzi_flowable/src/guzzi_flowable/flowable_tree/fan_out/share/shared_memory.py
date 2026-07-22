from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from logging import Logger
from threading import Lock
from typing import Never


from guzzi_contcert.typing import ContCert
from guzzi_single.typing import Observer as SingleObserver

from guzzi_flowable.cancellable import Cancellable
from guzzi_flowable.flowable_tree.fan_out.share.state_transitions import (
    ShareStateTransition,
)


@dataclass(frozen=False)
class ShareSharedMemory[U, E]:
    virtual_count_partition: dict[int, int]
    virtual_count: int
    async_index: int

    upstream: SingleObserver[None, Never]
    cancellable: Cancellable

    # # assign contcerts from cancelling to the corresponding
    # #   downstream observer
    # assigned_cert_lock: Lock
    # assigned_cert: dict[int, ContCert]

    # modified using lock
    transition_lock: Lock
    transition: ShareStateTransition
    # there is always one certificate too few
    # cert_lock: Lock
    cert: ContCert

    buffer_lock: Lock
    first_index: int
    buffer: deque[U]

    # stacks: tuple[StackTrace, ...]
    lambda_trace_logger: Logger
