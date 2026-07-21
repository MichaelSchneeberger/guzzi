from collections.abc import Iterable
import inspect
from pathlib import Path
import sys
import traceback

from dataclasses import dataclass


@dataclass(frozen=True)
class StackFrame:
    filename: str
    lineno: int | None
    name: str
    line: str | None

    def format(self) -> str:
        return f'  File "{self.filename}", line {self.lineno}\n    {self.line}'


@dataclass(frozen=True)
class StackTrace:
    frames: tuple[StackFrame, ...]

    def format(self, name: str | None):
        def gen_stack_lines():
            for frame in self.frames[::-1]:
                if name is not None and frame.filename.startswith(name):
                    break
                yield frame.format()

        lines = tuple(gen_stack_lines())
        return "\n".join(lines[::-1])


@dataclass(frozen=True)
class CompositionTrace:
    stack: StackTrace
    package_root: str

    def format(self, name: str | None):
        return self.stack.format(name)

@dataclass(frozen=True)
class LambdaTrace:
    stacks: tuple[CompositionTrace, ...]

    def format(self):
        def gen_trace_stack_lines():
            name = None
            for stack in self.stacks:
                yield stack.format(name)
                yield "  ~~~~~~"
                name = stack.package_root

        return "\n".join(gen_trace_stack_lines())

    def append(self, stack: CompositionTrace):
        return LambdaTrace(self.stacks + (stack,))


def init_empty_lambda_trace():
    return LambdaTrace(stacks=tuple())


def stack_trace_from_frames(
    stack_summary: Iterable[traceback.FrameSummary],
) -> StackTrace:
    def gen_frames():
        # Slice call stack to exclude internal library wrappers:
        # 1. extract_stack
        # 2. capture_stack_trace
        for obj in stack_summary:
            yield StackFrame(
                filename=obj.filename,
                lineno=obj.lineno,
                name=obj.name,
                line=obj.line,
            )

    frames = tuple(gen_frames())

    return StackTrace(
        frames=frames,
    )


def capture_composition_trace(
    index: int | None = None,
) -> CompositionTrace:

    if index is None:
        index = 0

    caller_filename = inspect.stack()[1].filename
    file_path = Path(caller_filename).resolve()

    frame = sys._getframe(1)
    package_name: str = frame.f_globals.get('__package__')

    depth = len(package_name.split('.'))

    # Climb up the directory tree matching the depth of the package package
    package_root = file_path.parents[depth - 1]   

    stack = stack_trace_from_frames(
        stack_summary=traceback.extract_stack()[: -index - 1],
    )

    return CompositionTrace(
        package_root=str(package_root),
        stack=stack,
    )


def format_lambda_trace(
    # msg: str,
    exception: Exception,
    lambda_stack: LambdaTrace,
    # filter: Callable[[str], bool] | None = None,
) -> str:
    stack = stack_trace_from_frames(
        stack_summary=traceback.extract_tb(exception.__traceback__)
    )

    def gen_lambda_stack():
        yield "Lambda Traceback:\n"
        yield lambda_stack.format()
        yield "\n"
        yield stack.format(lambda_stack.stacks[-1].package_root)

    return "".join(gen_lambda_stack())

