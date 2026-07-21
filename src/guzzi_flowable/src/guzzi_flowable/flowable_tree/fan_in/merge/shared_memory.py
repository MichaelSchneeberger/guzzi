from __future__ import annotations

from abc import ABC
from collections import deque
from threading import Lock

from dataclasses import dataclass
from typing import Never

from guzzi_contcert.typing import ContCert
from guzzi_single.typing import Observer as SingleObserver

from guzzi_flowable.cancellable import Cancellable
from guzzi_flowable.flowable_tree.observer import Observer
from guzzi_flowable.flowable_tree.fan_in.merge.state_transitions import MergeStateTransition


@dataclass(frozen=True)
class MergeNotifications[U](ABC): ...


@dataclass(frozen=True)
class OnNextMergeNotification[U](MergeNotifications[U]):
    item: U
    observer: SingleObserver[None, Never]


@dataclass(frozen=True)
class OnNextAndCompleteMergeNotification[U](MergeNotifications[U]):
    item: U


@dataclass(frozen=True)
class OnCompletedMergeNotification[U](MergeNotifications[U]): ...


@dataclass(frozen=False)
class MergeSharedMemory[U, E]:
    downstream: Observer[U, E]
    cancellables: dict[int, Cancellable]

    transition: MergeStateTransition
    transition_lock: Lock

    # there is always one certificate too few
    certs: list[ContCert]
    certs_lock: Lock

    notifications: deque[MergeNotifications[U]]
