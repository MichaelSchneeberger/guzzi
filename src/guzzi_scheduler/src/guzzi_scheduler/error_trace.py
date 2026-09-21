from dataclasses import dataclass
from typing import override

from guzzi_common import capture_stack_summary
from guzzi_common.typing import ErrorTrace, StackSummary


@dataclass
class StoppedErrorTrace(ErrorTrace):
    stack_stop: StackSummary | None
    stack_error: StackSummary
    msg: str

    @property
    @override
    def p_msg(self):
        return self.msg

    @override
    def format(self) -> str:
        def gen_lambda_stack():
            yield "Scheduler Stopped Traceback:"
            yield ""
            yield "Scheduler stopped at:"
            yield self.stack_stop.format() if self.stack_stop else "Not available"
            yield ""
            yield "Exception raised at:"
            yield self.stack_error.format()
            yield ""
            yield self.msg

        return "\n".join(gen_lambda_stack())


def capture_stopped_error_trace(
    msg: str,
    # stack_error: StackSummary,
    stack_stop: StackSummary | None,
) -> StoppedErrorTrace:
    return StoppedErrorTrace(
        stack_stop=stack_stop,
        stack_error=capture_stack_summary(),
        msg=msg,
    )


@dataclass
class ContCertErrorTrace(ErrorTrace):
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
            yield "ContCert Traceback (Scheduler):"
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


def capture_contcert_error_trace(
    msg: str,
    # stack_error: StackSummary,
    stack_cert: StackSummary,
    stack_task: StackSummary,
) -> ContCertErrorTrace:
    return ContCertErrorTrace(
        stack_cert=stack_cert,
        stack_task=stack_task,
        stack_error=capture_stack_summary(),
        # stack_error=stack_error,
        msg=msg,
    )
