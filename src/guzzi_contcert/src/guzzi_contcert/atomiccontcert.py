from __future__ import annotations
from dataclasses import dataclass, field
from logging import Logger
from threading import Lock
from typing import override

from guzzi_lambdatrace import capture_lambda_trace, format_lambda_traceback
from guzzi_lambdatrace.typing import StackSummary

from guzzi_contcert.contcert import ContCert


@dataclass
class AtomicContCert(ContCert):
    stacks: tuple[StackSummary, ...] = field(repr=False)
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
            exception = Exception(error_msg)
            tb = format_lambda_traceback(
                self.stacks,
                exception,
            )
            lambda_trace_logger.error(tb)
            raise exception

        # check async_index match
        if async_index != self.async_index:
            error_msg = f"The provided async_index {async_index} does not match the certificate async_index {self.async_index}."
            exception = Exception(error_msg)
            tb = format_lambda_traceback(
                self.stacks,
                exception,
            )
            lambda_trace_logger.error(tb)
            raise exception

        with self.lock:
            s_consumed = self.consumed
            self.consumed = True

        if s_consumed:
            error_msg = "The certificate has already been verified."
            exception = Exception(error_msg)
            tb = format_lambda_traceback(
                self.stacks,
                exception,
            )
            lambda_trace_logger.error(tb)
            raise exception

    """ Implement abstract methods from ContCert """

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


def init_atomic_cont_cert(
    virtual_count: int,
    async_index: int,
    stacks: tuple[StackSummary, ...],
):
    return AtomicContCert(
        stacks=capture_lambda_trace(
            name="Continuation Certificate",
            stacks=stacks,
        ),
        virtual_count=virtual_count,
        async_index=async_index,
        lock=Lock(),
        consumed=False,
    )

def init_empty_cert(
    async_index: int,
    stacks: tuple[StackSummary, ...],
):
    return init_atomic_cont_cert(
        virtual_count=0,
        async_index=async_index,
        stacks=stacks,
    )
