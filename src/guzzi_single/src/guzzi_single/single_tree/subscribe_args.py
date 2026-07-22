
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, replace
from typing import Self, override

from guzzi_lambdatrace.typing import LambdaTrace
from guzzi_scheduler.typing import Cancellation


# @dataclass
class SubscribeArgs(ABC):
    @property
    @abstractmethod
    def p_virtual_count(self) -> int:
        """ virtual multiplicity of a task execution """

    @property
    @abstractmethod
    def p_async_index(self) -> int: ...

    @property
    @abstractmethod
    def p_cancellation(self) -> Cancellation | None:
        """
        Allows to cancel the continuation. The cancellation is not executed immediately,
        but only when a new task associated with the continuation is scheduled.
        """

    @property
    @abstractmethod
    def p_lambda_stack(self) -> LambdaTrace: ...

    @abstractmethod
    def copy[V](
        self,
        /,
        virtual_count: int | None = None,
        async_index: int | None = None,
        lambda_stack: LambdaTrace | None = None,
        cancellation: Cancellation | None = None,
    ) -> Self: ...
        # def gen_args():
        #     if virtual_count is not None:
        #         yield "virtual_count", virtual_count
        #     if async_index is not None:
        #         yield "async_index", async_index
        #     if lambda_stack is not None:
        #         yield "lambda_stack", lambda_stack
        #     if cancellation is not None:
        #         yield "cancellation", cancellation
        #
        # args = dict(gen_args())
        # return replace(self, **args)


@dataclass
class SubscribeArgsImpl(SubscribeArgs):
    # virtual_count of the continuation certificate returned by the subscribe method
    virtual_count: int

    async_index: int

    cancellation: Cancellation | None

    lambda_stack: LambdaTrace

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
    def p_cancellation(self) -> Cancellation | None:
        return self.cancellation

    @property
    @override
    def p_lambda_stack(self) -> LambdaTrace:
        return self.lambda_stack

    @override
    def copy[V](
        self,
        /,
        virtual_count: int | None = None,
        async_index: int | None = None,
        lambda_stack: LambdaTrace | None = None,
        cancellation: Cancellation | None = None,
    ) -> Self:
        def gen_args():
            if virtual_count is not None:
                yield "virtual_count", virtual_count
            if async_index is not None:
                yield "async_index", async_index
            if lambda_stack is not None:
                yield "lambda_stack", lambda_stack
            if cancellation is not None:
                yield "cancellation", cancellation

        args = dict(gen_args())
        return replace(self, **args)


def init_subscribe_args(
    virtual_count: int,
    async_index: int,
    lambda_stack: LambdaTrace,
    cancellation: Cancellation | None = None,
) -> SubscribeArgs:
    return SubscribeArgsImpl(
        virtual_count=virtual_count,
        async_index=async_index,
        lambda_stack=lambda_stack,
        cancellation=cancellation,
    )
