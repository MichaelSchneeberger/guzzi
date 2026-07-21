from __future__ import annotations
from dataclasses import dataclass, field
from logging import Logger
from threading import Lock
from typing import override

from guzzi_contcert.utils import StackSummary, capture_stack_summary, format_paired_traceback
from guzzi_contcert.contcert import ContCert


@dataclass
class AtomicContCert(ContCert):
    stack: StackSummary = field(repr=False)
    virtual_count: int
    async_index: int
    lock: Lock = field(repr=False)
    consumed: bool
 
    @override
    def consume(
        self,
        virtual_count: int,
        async_index: int,
        lambda_trace_logger: Logger,
    ) -> None:

        # check virtual_count match
        if virtual_count != self.virtual_count:
            error_msg = f"The provided virtual_count {virtual_count} does not match the certificate virtual count {self.virtual_count}."
            tb = format_paired_traceback(
                msg=error_msg,
                stack=self.stack,
            )
            lambda_trace_logger.error(tb)
            raise Exception(error_msg)

        # check async_index match
        if async_index != self.async_index:
            error_msg = f"The provided async_index {async_index} does not match the certificate async_index {self.async_index}."
            tb = format_paired_traceback(
                msg=error_msg,
                stack=self.stack,
            )
            lambda_trace_logger.error(tb)
            raise Exception(error_msg)

        with self.lock:
            s_consumed = self.consumed
            self.consumed = True

        if s_consumed:
            error_msg = "The certificate has already been verified."
            tb = format_paired_traceback(
                msg=error_msg,
                stack=self.stack,
            )
            lambda_trace_logger.error(tb)
            raise Exception(error_msg)

    """ Implement abstract methods from guzzi_contcert """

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
    def p_is_consumed(self) -> bool:
        return self.consumed


def init_atomic_contcert(
    virtual_count: int,
    async_index: int,
):
    return AtomicContCert(
        stack=capture_stack_summary(),
        virtual_count=virtual_count,
        async_index=async_index,
        lock=Lock(),
        consumed=False,
    )

def init_empty_contcert(
    async_index: int,
):
    return init_atomic_contcert(
        virtual_count=0,
        async_index=async_index,
    )
