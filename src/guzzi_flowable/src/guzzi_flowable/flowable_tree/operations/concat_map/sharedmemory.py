from __future__ import annotations

from dataclasses import dataclass
from threading import Lock

from guzzi_reactive_primitives.cancellable import Cancellable
from guzzi_flowable.flowable_tree.operations.concatmap.state_transitions import ConcatMapStateTransition


@dataclass
class ConcatMapSharedMemory:
    upstream_cancellable: Cancellable

    transition: ConcatMapStateTransition
    lock: Lock
