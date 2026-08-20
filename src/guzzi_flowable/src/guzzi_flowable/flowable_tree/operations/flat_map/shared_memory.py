from __future__ import annotations

from collections import deque
from threading import Lock

from dataclasses import dataclass

from guzzi_contcert.typing import ContCert
from guzzi_flowable.cancellable import Cancellable
from guzzi_flowable.flowable_tree.notifications import Notification
from guzzi_flowable.flowable_tree.observer import Observer
from guzzi_flowable.flowable_tree.operations.flat_map.states import FlatMapState


@dataclass(frozen=False)
class FlatMapSharedMemory[U, E]:
    downstream: Observer[U, E]

    state: FlatMapState
    state_lock: Lock

    # there is always one certificate too few
    certs: list[ContCert]
    certs_lock: Lock

    # cancellables: dict[int, Cancellable]
    # upstream_cancellable: Cancellable

    notifications: deque[Notification[U, E]]
