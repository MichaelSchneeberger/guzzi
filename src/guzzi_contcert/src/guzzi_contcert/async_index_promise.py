from __future__ import annotations

from dataclasses import dataclass, field
from threading import Lock

from guzzi_contcert.error_trace import (
    StackSummary,
    capture_stack_summary,
    capture_contcert_error_trace,
)
from guzzi_contcert.atomic_contcert import init_atomic_contcert
from guzzi_contcert.contcert import ContCert
from guzzi_contcert.errors import ErrorTrace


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
        cert: ContCert,
        stack: StackSummary,
    ) -> ContCert | ErrorTrace:

        match result := cert.consume(
            virtual_count=self.requested_virtual_count,
            async_index=self.requested_async_index,
            stack=stack,
        ):
            case ErrorTrace():
                return result
            case _:
                pass

        with self.lock:
            is_consumed = self.consumed
            self.consumed = True

        if is_consumed:
            error_msg = "The AsyncIndexPromise is already consumed."
            tb = capture_contcert_error_trace(
                stack_1=self.stack,
                stack_2=stack,
                msg=error_msg,
            )
            return tb

        return init_atomic_contcert(
            virtual_count=self.virtual_count,
            async_index=self.async_index,
        )


def init_async_index_promise(
    cert: ContCert,
    virtual_count: int,
    async_index: int,
    stack: StackSummary,
) -> tuple[AsyncIndexPromise, ContCert] | ErrorTrace:
    match result := cert.consume(
        virtual_count=cert.p_virtual_count,
        async_index=cert.p_async_index,
        stack=stack,
    ):
        case ErrorTrace():
            return result
        case _:
            pass

    result_cert = init_atomic_contcert(
        virtual_count=virtual_count,
        async_index=async_index,
    )

    promise = AsyncIndexPromise(
        stack=capture_stack_summary(),
        virtual_count=cert.p_virtual_count,
        async_index=cert.p_async_index,
        requested_virtual_count=virtual_count,
        requested_async_index=async_index,
        lock=Lock(),
        consumed=False,
    )

    return promise, result_cert
