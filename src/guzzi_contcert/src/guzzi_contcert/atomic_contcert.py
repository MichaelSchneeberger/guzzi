from __future__ import annotations
from dataclasses import dataclass, field
from threading import Lock
from typing import override

from guzzi_contcert.error_trace import (
    ErrorTrace,
    StackSummary,
    capture_stack_summary,
    capture_paired_error_trace,
)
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
        stack: StackSummary,
    ) -> None | ErrorTrace:
        # check virtual_count match
        if virtual_count != self.virtual_count:
            error_msg = f"The provided virtual_count {virtual_count} does not match the certificate virtual count {self.virtual_count}."
            tb = capture_paired_error_trace(
                msg=error_msg,
                stack_1=self.stack,
                stack_2=stack,
            )
            return tb

        # check async_index match
        if async_index != self.async_index:
            error_msg = f"The provided async_index {async_index} does not match the certificate async_index {self.async_index}."
            tb = capture_paired_error_trace(
                msg=error_msg,
                stack_1=self.stack,
                stack_2=stack,
            )
            return tb

        with self.lock:
            s_consumed = self.consumed
            self.consumed = True

        if s_consumed:
            error_msg = "The certificate has already been verified."
            tb = capture_paired_error_trace(
                msg=error_msg,
                stack_1=self.stack,
                stack_2=stack,
            )
            return tb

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
