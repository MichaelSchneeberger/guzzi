from __future__ import annotations

from dataclasses import dataclass

from guzzi_contcert.typing import ContCert

from guzzi_reactive_primitives.cancellable import Cancellable


class ConcatMapState:
    pass


@dataclass(frozen=False)
class ActiveState(ConcatMapState):
    cancellable: Cancellable


@dataclass(frozen=True)
class CancelledState(ConcatMapState):
    cancellable: Cancellable
    certificate: ContCert
