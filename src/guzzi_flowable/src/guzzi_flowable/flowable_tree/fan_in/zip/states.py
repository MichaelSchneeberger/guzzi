from __future__ import annotations

from abc import ABC
from dataclasses import dataclass


class ZipState:
    pass


@dataclass(frozen=True)
class ErrorState(ZipState):
    msg: str


@dataclass(frozen=True)
class ActiveState(ZipState, ABC):
    # Upstream observable IDs (ID is given during subscription)
    #   that are expected to emit an item or terminate.
    requested_ids: set[int]

    # Upstream observable IDs that completed
    # A completed upstream observable does not automatically
    #   complete the Zip observable. Instead, the Zip observable
    #   completes when an item is requested (via the zip_func) 
    #   from a completed upstream observable.
    completed_ids: set[int]


@dataclass(frozen=True)
class CompletedState(ZipState, ABC):
    # Upon completion of the Zip observable, a Contcert is assigned
    #   to every requested upstream observable.
    assigned_ids: dict[int, int]


@dataclass(frozen=True, slots=True)
class StopContinuationState(CompletedState):
    index: int
