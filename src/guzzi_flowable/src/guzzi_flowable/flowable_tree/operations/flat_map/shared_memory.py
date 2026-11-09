from __future__ import annotations

from collections import deque
from threading import Lock

from dataclasses import dataclass

from guzzi_reactive_primitives.typing import Cancellable

from guzzi_contcert.typing import ContCert
from guzzi_flowable.flowable_tree.notifications import Notification
from guzzi_flowable.flowable_tree.observer import Observer
from guzzi_flowable.flowable_tree.operations.flat_map.state_machine import FlatMapState


@dataclass(frozen=False)
class FlatMapSharedMemory[U, E]:
    downstream: Observer[U, E]
    cancellables: dict[int, Cancellable]

    state_lock: Lock
    state: FlatMapState

    # there is always one certificate too few
    certs: list[ContCert]

    # notifications: deque[Notification[U, E]]
    notifications: dict[int, Notification[U, E]]
