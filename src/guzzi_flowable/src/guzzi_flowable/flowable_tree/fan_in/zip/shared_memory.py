
from __future__ import annotations


from collections import deque
from threading import Lock
from typing import Callable, Never

from dataclasses import dataclass

from guzzi_contcert.typing import ContCert
from guzzi_single.typing import Observer as SingleObserver

from guzzi_flowable.cancellable import Cancellable
from guzzi_flowable.flowable_tree.observer import Observer
from guzzi_flowable.flowable_tree.fan_in.zip.state_transitions import ZipStateTransition


@dataclass
class ZipSharedMemory[U, A, E]:
    downstream: Observer[A, E]
    zip_func: Callable[[dict[int, U], A], tuple[A, set[int]]]
    acc: A
    n_children: int
    cancellables: dict[int, Cancellable]
    transition: ZipStateTransition
    transition_lock: Lock

    # there is always one certificate too few
    certs: list[ContCert]
    certs_lock: Lock

    # concurrently add to the Deque
    items: deque[tuple[int, U]]
    upstream: deque[tuple[int, SingleObserver[None, Never]]]
