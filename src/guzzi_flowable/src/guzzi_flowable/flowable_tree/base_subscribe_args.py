from __future__ import annotations
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Self

from guzzi_lambdatrace.typing import LambdaTrace
from guzzi_scheduler.typing import Scheduler
from guzzi_single.abc import (
    BaseSubscribeArgs as SingleSubscribeArgs,
)

@dataclass
class BaseSubscribeArgs(SingleSubscribeArgs, ABC):
    """
    Summarizes arguments of the ``unsafe_subscribe` method of a FlowableNode.
    """

    # @property
    # @abstractmethod
    # def p_virtual_count(self) -> int:
    #     """ virtual multiplicity of a task execution """
    #
    # @property
    # @abstractmethod
    # def p_async_index(self) -> int: ...
    #
    # @property
    # @abstractmethod
    # def p_scheduler(self) -> Scheduler:
    #     """ default scheduler when no explicit scheduler is provided """
    #
    # @property
    # @abstractmethod
    # def p_lambda_stack(self) -> LambdaTrace: ...
    #
    # @abstractmethod
    # def update_basics[V](
    #     self, /,
    #     virtual_count: int | None = None,
    #     async_index: int | None = None,
    #     scheduler: Scheduler | None = None,
    #     lambda_stack: LambdaTrace | None = None,
    # ) -> Self: ...

