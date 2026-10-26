from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, replace
from typing import Self, override

from guzzi_reactive_primitives.discover_and_assign import DiscoverAndAssignValue


from guzzi_lambdatrace.typing import LambdaTrace
from guzzi_scheduler.typing import Scheduler


class BaseSubscribeArgs(DiscoverAndAssignValue, ABC):
    @property
    @abstractmethod
    def p_virtual_count(self) -> int:
        """virtual multiplicity of a task execution"""

    @property
    @abstractmethod
    def p_async_index(self) -> int: ...

    @property
    @abstractmethod
    def p_lambda_stack(self) -> LambdaTrace: ...

    @property
    @abstractmethod
    def p_scheduler(self) -> Scheduler:
        """default scheduler when no explicit scheduler is provided"""

    @abstractmethod
    def update_basics[V](
        self,
        /,
        virtual_count: int | None = None,
        async_index: int | None = None,
        scheduler: Scheduler | None = None,
        lambda_stack: LambdaTrace | None = None,
    ) -> Self: ...


@dataclass(frozen=True)
class BaseSubscribeArgsImpl(BaseSubscribeArgs):
    # virtual_count of the continuation certificate returned by the subscribe method
    virtual_count: int

    async_index: int

    lambda_stack: LambdaTrace

    scheduler: Scheduler

    @property
    @override
    def p_virtual_count(self) -> int:
        return self.virtual_count

    @property
    @override
    def p_async_index(self) -> int:
        return self.async_index

    @property
    @override
    def p_lambda_stack(self) -> LambdaTrace:
        return self.lambda_stack

    @property
    @override
    def p_scheduler(self) -> Scheduler:
        return self.scheduler

    @override
    def update_basics[V](
        self,
        /,
        virtual_count: int | None = None,
        async_index: int | None = None,
        scheduler: Scheduler | None = None,
        lambda_stack: LambdaTrace | None = None,
    ) -> Self:
        def gen_args():
            if virtual_count is not None:
                yield "virtual_count", virtual_count
            if async_index is not None:
                yield "async_index", async_index
            if lambda_stack is not None:
                yield "lambda_stack", lambda_stack
            if scheduler is not None:
                yield "scheduler", scheduler

        args = dict(gen_args())
        return replace(self, **args)

    @override
    def merge(  # pyright: ignore[reportIncompatibleMethodOverride]
        self,
        other: Self,
    ) -> Self:
        return self.update_basics(
            virtual_count=self.virtual_count + other.p_virtual_count,
            async_index=max(self.async_index, other.p_async_index),
        )


def init_subscribe_args(
    virtual_count: int,
    async_index: int,
    lambda_stack: LambdaTrace,
    scheduler: Scheduler,
) -> BaseSubscribeArgs:
    return BaseSubscribeArgsImpl(
        virtual_count=virtual_count,
        async_index=async_index,
        lambda_stack=lambda_stack,
        scheduler=scheduler,
    )
