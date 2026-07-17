from __future__ import annotations

from dataclasses import dataclass, field
from logging import Logger
from threading import Lock

from guzzi_contcert.utils import StackSummary, capture_stack_summary, format_paired_traceback
from guzzi_contcert.atomiccontcert import init_atomic_contcert
from guzzi_contcert.contcert import ContCert


@dataclass(repr=False)
class AsyncIndexPromise:
    stack: StackSummary = field(repr=False)
    virtual_count: int
    async_index: int
    requested_virtual_count: int
    requested_async_index: int
    lock: Lock
    consumed: bool

    def consume(
        self,
        lambda_trace_logger: Logger,
    ) -> ContCert:
        with self.lock:
            is_consumed = self.consumed
            self.consumed = True

        if is_consumed:
            error_msg = "The AsyncIndexPromise is already consumed."
            tb = format_paired_traceback(
                stack=self.stack,
                msg=error_msg,
            )
            lambda_trace_logger.error(tb)
            raise Exception(error_msg)

        return init_atomic_contcert(
            virtual_count=self.virtual_count,
            async_index=self.async_index,
        )


def init_async_index_promise(
    cert: ContCert,
    lambda_trace_logger: Logger,
    virtual_count: int,
    async_index: int,
):
    cert.consume(
        virtual_count=cert.p_virtual_count,
        async_index=cert.p_async_index,
        lambda_trace_logger=lambda_trace_logger,
    )

    return AsyncIndexPromise(
        stack=capture_stack_summary(),
        virtual_count=cert.p_virtual_count,
        async_index=cert.p_async_index,
        requested_virtual_count=virtual_count,
        requested_async_index=async_index,
        lock=Lock(),
        consumed=False,
    )
