from __future__ import annotations
from dataclasses import dataclass, field
from typing import override

from guzzi_common import capture_stack_summary
from guzzi_common.typing import ErrorTrace, StackSummary

from guzzi_contcert.error_trace import (
    ContCertErrorTrace,
    capture_contcert_error_trace,
)
from guzzi_contcert.contcert import ContCert


@dataclass
class CompositeContCert(ContCert):
    stack: StackSummary = field(repr=False)
    virtual_count: int
    async_index: int
    underlying: list[ContCert]

    @property
    @override
    def p_virtual_count(self) -> int:
        return self.virtual_count
        # return sum(c.p_virtual_count for c in self.underlying)

    @property
    @override
    def p_async_index(self) -> int:
        return self.async_index
        # return self.underlying[0].p_async_index

    @property
    @override
    def p_is_consumed(self) -> bool:
        def gen_is_consumed():
            for c in self.underlying:
                yield c.p_is_consumed

        return any(gen_is_consumed())

    @override
    def consume(
        self,
        virtual_count: int,
        async_index: int,
    ) -> None | ContCertErrorTrace:
        vc_sum = self.p_virtual_count

        if virtual_count != vc_sum:
            error_msg = (
                f"The provided virtual_count {virtual_count} "
                f"does not match the virtual count sum {vc_sum}."
            )
            tb = capture_contcert_error_trace(
                msg=error_msg,
                stack_init=self.stack,
            )
            return tb

        for c in self.underlying:
            match c.consume(
                virtual_count=c.p_virtual_count,
                async_index=self.async_index,
            ):
                case ErrorTrace() as error:
                    return error
                case None:
                    pass



def init_composite_contcert(
    underlying: list[ContCert]
):
    return CompositeContCert(
        stack=capture_stack_summary(),
        underlying=underlying,
        virtual_count=sum(c.p_virtual_count for c in underlying),
        async_index=underlying[0].p_async_index,
    )

