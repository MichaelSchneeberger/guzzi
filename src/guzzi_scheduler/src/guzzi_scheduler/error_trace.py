from dataclasses import dataclass
from typing import override

from guzzi_contcert import capture_stack_summary
from guzzi_contcert.abc import ErrorTrace
from guzzi_contcert.typing import StackSummary


@dataclass
class TripleErrorTrace(ErrorTrace):
    # Stack pointing to where the Certificate was created
    stack_cert: StackSummary

    # Stack pointing to where the expected virtual_count and async_index are defined
    stack_task: StackSummary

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
            yield "Scheduler Traceback (creation -> failure):"
            yield ""
            yield "ContCert created at:"
            yield self.stack_cert.format()
            yield ""
            yield "Task Traceback:"
            yield self.stack_task.format()
            yield ""
            yield "Exception raised at:"
            yield self.stack_error.format()
            yield ""
            yield self.msg

        return "\n".join(gen_lambda_stack())


def init_triple_error_trace(
    msg: str,
    stack_error: StackSummary,
    stack_cert: StackSummary,
    stack_task: StackSummary,
) -> TripleErrorTrace:
    return TripleErrorTrace(
        stack_cert=stack_cert,
        stack_task=stack_task,
        stack_error=stack_error,
        msg=msg,
    )
