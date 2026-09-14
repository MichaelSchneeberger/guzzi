from dataclasses import dataclass
from typing import override

from guzzi_common import capture_stack_summary
from guzzi_common.typing import ErrorTrace, StackSummary


@dataclass
class ContCertErrorTrace(ErrorTrace):
    """
    A certificate is checked against the expected virtual_count and async_index when being consumed.
    """

    # Stack pointing to where the Certificate was created
    stack_init: StackSummary

    # Stack pointing to where the Certificate is consumed
    stack_error: StackSummary
    msg: str

    @property
    @override
    def p_msg(self):
        return self.msg

    @override
    def format(self) -> str:
        def gen_lambda_stack():
            yield "ContCert Traceback (creation -> failure):"
            yield ""
            yield "ContCert created at:"
            yield self.stack_init.format()
            yield ""
            yield "Exception raised at:"
            yield self.stack_error.format()
            yield ""
            yield self.msg

        return "\n".join(gen_lambda_stack())


def capture_contcert_error_trace(
    msg: str,
    stack_init: StackSummary,
) -> ContCertErrorTrace:
    stack_error = capture_stack_summary(index=1)
    return ContCertErrorTrace(
        stack_init=stack_init,
        stack_error=stack_error,
        msg=msg,
    )
