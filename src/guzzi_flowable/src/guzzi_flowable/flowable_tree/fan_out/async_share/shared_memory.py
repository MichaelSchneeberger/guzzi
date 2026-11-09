from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from logging import Logger
from threading import Lock
from typing import Never

from guzzi_contcert.typing import AsyncIndexTranslation, ContCert
from guzzi_single.typing import Observer as SingleObserver

from guzzi_reactive_primitives.cancellable import Cancellable
from guzzi_flowable.flowable_tree.fan_out.async_share.state_transitions import (
    ShareStateTransition,
)


@dataclass(frozen=False)
class AsyncShareSharedMemory[U, E]:
    virtual_count_partition: dict[int, int]
    async_index_partition: dict[int, int]
    # virtual_count: int
    async_index: int

    upstream: SingleObserver[None, Never] | None
    cert: ContCert
    cancellable: Cancellable

    # there is always one certificate too few
    async_translation: AsyncIndexTranslation

    # modified using lock
    transition_lock: Lock
    transition: ShareStateTransition

    buffer_lock: Lock
    first_index: int
    buffer: deque[U]

    stacks: tuple[StackTrace, ...]
    lambda_trace_logger: Logger
