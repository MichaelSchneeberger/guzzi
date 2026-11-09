
from __future__ import annotations


from collections import deque
from threading import Lock
from typing import Callable

from dataclasses import dataclass

from guzzi_contcert.typing import ContCert
from guzzi_flowable.flowable_tree.fan_in.zip.state_machine import ZipState
from guzzi_flowable.flowable_tree.request_observer import RequestObserver

from guzzi_reactive_primitives.cancellable import Cancellable
from guzzi_flowable.flowable_tree.observer import Observer


@dataclass
class ZipSharedMemory[U, A, E]:
    downstream: Observer[A, E]
    zip_func: Callable[[dict[int, U], A], tuple[A, set[int]]]
    acc: A
    n_children: int
    cancellables: dict[int, Cancellable]

    state_lock: Lock
    state: ZipState

    # there is always one certificate too few
    certs: list[ContCert]
    certs_lock: Lock

    # concurrently add to the Deque
    items: deque[tuple[int, U]]
    upstream: deque[tuple[int, RequestObserver]]
