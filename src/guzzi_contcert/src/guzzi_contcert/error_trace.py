from abc import ABC, abstractmethod
from dataclasses import dataclass
import traceback
from typing import override


@dataclass(frozen=True)
class FrameSummary:
    filename: str
    lineno: int | None
    name: str
    line: str | None

    def format(self) -> str:
        return f'  File "{self.filename}", line {self.lineno}\n    {self.line}'


@dataclass(frozen=True)
class StackSummary:
    frames: tuple[FrameSummary, ...]

    def format(self):
        def gen_stack_lines():
            for frame in self.frames:
                yield frame.format()

        return "\n".join(gen_stack_lines())


def capture_stack_summary(
    index: int | None = None,
) -> StackSummary:
    if index is None:
        index = 0

    def gen_frames():
        # Slice call stack to exclude internal library wrappers:
        # 1. extract_stack
        # 2. capture_stack_trace
        for obj in traceback.extract_stack()[: -index - 3]:
            yield FrameSummary(
                filename=obj.filename,
                lineno=obj.lineno,
                name=obj.name,
                line=obj.line,
            )

    frames = tuple(gen_frames())

    return StackSummary(
        frames=frames,
    )


class ErrorTrace(ABC):
    @property
    @abstractmethod
    def p_msg(self) -> str: ...

    @abstractmethod
    def format(self) -> str: ...


@dataclass
class SingleErrorTrace(ErrorTrace):
    stack: StackSummary
    msg: str

    @property
    @override
    def p_msg(self):
        return self.msg

    @override
    def format(self) -> str:
        def gen_lambda_stack():
            yield "Traceback:"
            yield self.stack.format()
            yield self.msg

        return "\n".join(gen_lambda_stack())


def capture_single_error_trace(
    msg: str,
) -> SingleErrorTrace:
    stack = capture_stack_summary(index=1)

    return SingleErrorTrace(
        stack=stack,
        msg=msg,
    )


@dataclass
class PairedErrorTrace(ErrorTrace):
    stack_1: StackSummary
    stack_2: StackSummary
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
            yield self.stack_1.format()
            yield ""
            yield "Exception raise after returning from task:"
            yield self.stack_2.format()
            yield ""
            yield "Exception raised at:"
            yield self.stack_error.format()
            yield ""
            yield self.msg

        return "\n".join(gen_lambda_stack())


def capture_paired_error_trace(
    msg: str,
    stack_1: StackSummary,
    stack_2: StackSummary,
) -> PairedErrorTrace:
    stack_error = capture_stack_summary(index=1)
    return PairedErrorTrace(
        stack_1=stack_1,
        stack_2=stack_2,
        stack_error=stack_error,
        msg=msg,
    )

