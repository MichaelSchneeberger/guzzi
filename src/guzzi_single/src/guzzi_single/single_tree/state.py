from abc import ABC
from dataclasses import dataclass

from guzzi_reactive_primitives.abc import BaseState, BaseStateImpl
from guzzi_single.single_tree.fan_out.share import (
    ShareSingleState,
    ShareSingleStateImpl,
)


class State(
    ShareSingleState,
    BaseState,
    ABC,
):
    pass


@dataclass(frozen=True)
class StateImpl(
    ShareSingleStateImpl,
    BaseStateImpl,
    State,
):
    pass
