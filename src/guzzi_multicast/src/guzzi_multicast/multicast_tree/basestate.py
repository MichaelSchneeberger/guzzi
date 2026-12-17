from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import override

from guzzi_reactive_primitives.typing import ItemScheduler
from guzzi_reactive_primitives.abc import BaseState as ReactiveBaseState
from guzzi_reactive_primitives.impl import BaseStateImpl as ReactiveBaseStateImpl


class BaseState(ReactiveBaseState, ABC):
    @property
    @abstractmethod
    def p_multicast_item_schedulers(self) -> list[ItemScheduler]: ...


@dataclass(frozen=True)
class BaseStateImpl(BaseState, ReactiveBaseStateImpl):
    multicast_item_schedulers: list[ItemScheduler]

    @property
    @override
    def p_multicast_item_schedulers(self) -> list[ItemScheduler]:
        return self.multicast_item_schedulers

