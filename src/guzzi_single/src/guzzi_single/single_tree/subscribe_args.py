
from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Self

from guzzi_lambdatrace.typing import LambdaStackSummary
from guzzi_scheduler.typing import Cancellation


@dataclass
class SubscribeArgs:
    # virtual_count of the continuation certificate returned by the subscribe method
    virtual_count: int

    async_index: int

    # Allows to cancel the continuation. The cancellation is not executed immediately,
    # but only when a new task associated with the continuation is scheduled.
    cancellation: Cancellation | None

    lambda_stack: LambdaStackSummary

    def copy[V](
        self,
        /,
        virtual_count: int | None = None,
        async_index: int | None = None,
        lambda_stack: LambdaStackSummary | None = None,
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
    lambda_stack: LambdaStackSummary,
    cancellation: Cancellation | None = None,
) -> SubscribeArgs:
    return SubscribeArgs(
        virtual_count=virtual_count,
        async_index=async_index,
        lambda_stack=lambda_stack,
        cancellation=cancellation,
    )
