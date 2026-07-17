import inspect
from pathlib import Path
import sys
import traceback

from dataclasses import dataclass
from typing import Callable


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

    def format(self, name: str | None):
        def gen_stack_lines():
            for frame in self.frames[::-1]:
                if name is not None and frame.filename.startswith(name):
                    break
                yield frame.format()

        lines = tuple(gen_stack_lines())
        return "\n".join(lines[::-1])


@dataclass(frozen=True)
class NamedStackSummary:
    # frames: tuple[FrameSummary, ...]
    stack: StackSummary
    name: str

    def format(self, name: str | None):
        return self.stack.format(name)

@dataclass(frozen=True)
class LambdaStackSummary:
    stacks: tuple[NamedStackSummary, ...]

    def format(self):
        def gen_trace_stack_lines():
            name = None
            for stack in self.stacks:
                # yield f'[ -- "{stack.name}" begin -- ]'
                yield stack.format(name)
                yield "  ~~~~~~"
                # yield f'[ -- "{stack.name}" end -- ]'
                name = stack.name

        return "\n".join(gen_trace_stack_lines())

    def append(self, stack: NamedStackSummary):
        return LambdaStackSummary(self.stacks + (stack,))


def init_empty_lambda_stack():
    return LambdaStackSummary(stacks=tuple())


def _capture_stack_summary(
    # name: str,
    stack_summary: traceback.StackSummary,
) -> StackSummary:
    def gen_frames():
        # Slice call stack to exclude internal library wrappers:
        # 1. extract_stack
        # 2. capture_stack_trace
        for obj in stack_summary:
            yield FrameSummary(
                filename=obj.filename,
                lineno=obj.lineno,
                name=obj.name,
                line=obj.line,
            )

    frames = tuple(gen_frames())

    return StackSummary(
        # name=name,
        frames=frames,
        # stack=StackSummary(frames=frames),
    )


def capture_stack_summary(
    # name: str,
    # stack: LambdaStackSummary | None = None,
    index: int | None = None,
) -> NamedStackSummary:

    if index is None:
        index = 0

    caller_filename = inspect.stack()[1].filename
    file_path = Path(caller_filename).resolve()

    frame = sys._getframe(1)
    package_name: str = frame.f_globals.get('__package__')

    depth = len(package_name.split('.'))

    # Climb up the directory tree matching the depth of the package package
    package_root = file_path.parents[depth - 1]   

    stack = _capture_stack_summary(
        stack_summary=traceback.extract_stack()[: -index - 1],
    )

    return NamedStackSummary(
        name=str(package_root),
        stack=stack,
    )


def format_lambda_traceback(
    # msg: str,
    exception: Exception,
    lambda_stack: LambdaStackSummary,
    # filter: Callable[[str], bool] | None = None,
) -> str:
    stack = _capture_stack_summary(
        stack_summary=traceback.extract_tb(exception.__traceback__)
    )
    # if filter is None:
    #
    #     def filter(_):
    #         return True

    def gen_lambda_stack():
        yield "Lambda Traceback:\n"
        yield lambda_stack.format()
        yield "\n"
        yield stack.format(lambda_stack.stacks[-1].name)

    return "".join(gen_lambda_stack())

