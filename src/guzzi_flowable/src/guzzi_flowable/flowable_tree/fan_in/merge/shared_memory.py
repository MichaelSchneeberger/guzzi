from __future__ import annotations

from abc import ABC
from collections import deque
from threading import Lock

from dataclasses import dataclass

from guzzi_contcert.typing import ContCert
from guzzi_flowable.flowable_tree.request_observer import RequestObserver

from guzzi_flowable.flowable_tree.fan_in.merge.state_machine import MergeState
from guzzi_reactive_primitives.cancellable import Cancellable
from guzzi_flowable.flowable_tree.observer import Observer


@dataclass(frozen=True)
class MergeNotifications[U](ABC): ...


@dataclass(frozen=True)
class OnNextMergeNotification[U](MergeNotifications[U]):
    item: U
    observer: RequestObserver


@dataclass(frozen=True)
class OnNextAndCompleteMergeNotification[U](MergeNotifications[U]):
    item: U


@dataclass(frozen=True)
class OnCompletedMergeNotification[U](MergeNotifications[U]): ...


@dataclass(frozen=False)
class MergeSharedMemory[U, E]:
    downstream: Observer[U, E]
    cancellables: dict[int, Cancellable]

    state_lock: Lock
    state: MergeState

    # there is always one certificate too few
    certs: list[ContCert]
    certs_lock: Lock

    notifications: deque[MergeNotifications[U]]
