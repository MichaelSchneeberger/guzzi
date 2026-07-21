from __future__ import annotations

from threading import Lock

from dataclasses import dataclass

from guzzi_flowable.cancellable import Cancellable
from guzzi_flowable.flowable_tree.observer import Observer
from guzzi_flowable.flowable_tree.operations.flatmap.state_transitions import (
    FlatMapStateTransition,
)


@dataclass(frozen=False)
class FlatMapSharedMemory:
    downstream: Observer
    transition: FlatMapStateTransition
    lock: Lock
    cancellables: dict[int, Cancellable]
    upstream_cancellable: Cancellable
