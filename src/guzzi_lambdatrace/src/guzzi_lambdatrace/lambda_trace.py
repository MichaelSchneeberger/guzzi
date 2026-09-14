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
        return (
            f'  File "{self.filename}", line {self.lineno}\n' #, in {self.name}\n'
            + f"    {self.line}"
        )


@dataclass(frozen=True)
class StackTrace:
    frames: tuple[StackFrame, ...]

    def format(self, path: str | None):  # , func_name: str | None):
        def gen_stack_lines():
            for frame in self.frames[::-1]:
                if (path is not None and frame.filename.startswith(path)) and False:
                    # if func_name is not None and frame
                    break
                yield frame.format()

        lines = tuple(gen_stack_lines())
        return "\n".join(lines[::-1])


def stack_trace_from_frames(
    stack_summary: Iterable[traceback.FrameSummary],
) -> StackTrace:
    def gen_frames():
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


# def capture_stack_trace(
#     index: int | None = None,
# ) -> StackTrace:
#     if index is None:
#         index = 0
#
#     def gen_frames():
#         # Slice call stack to exclude internal library wrappers:
#         # 1. extract_stack
#         # 2. capture_stack_trace
#         for obj in traceback.extract_stack()[: -index - 3]:
#             yield StackFrame(
#                 filename=obj.filename,
#                 lineno=obj.lineno,
#                 name=obj.name,
#                 line=obj.line,
#             )
#
#     frames = tuple(gen_frames())
#
#     return StackTrace(
#         frames=frames,
#     )


@dataclass(frozen=True)
class LambdaFrame:
    stack: StackTrace
    package_root: str
    # func_name: str

    def format(self, path: str | None):
        return self.stack.format(path)


def capture_lambda_frame(
    index: int | None = None,
) -> LambdaFrame:

    if index is None:
        index = 0

    caller_filename = inspect.stack()[1].filename
    file_path = Path(caller_filename).resolve()

    frame = sys._getframe(1)
    package_name: str = frame.f_globals.get("__package__")

    depth = len(package_name.split("."))

    # Climb up the directory tree matching the depth of the package package
    package_root = file_path.parents[depth - 1]

    stack = stack_trace_from_frames(
        stack_summary=traceback.extract_stack()[: -index - 1],
    )
    # print(package_root)

    return LambdaFrame(
        package_root=str(package_root),
        stack=stack,
    )


@dataclass(frozen=True)
class LambdaTrace:
    stacks: tuple[LambdaFrame, ...]

    def format(self):
        def gen_trace_stack_lines():
            package_root = None
            for stack in self.stacks:
                stack_format = stack.format(package_root)
                if stack_format:
                    yield stack_format
                    yield "  ~~~~~~"
                package_root = stack.package_root

        return "\n".join(gen_trace_stack_lines())

    def append(self, stack: LambdaFrame):
        return LambdaTrace(self.stacks + (stack,))


def init_empty_lambda_trace():
    return LambdaTrace(stacks=tuple())


@dataclass(frozen=True)
class LambdaTraceError:
    exception: Exception
    lambda_trace: LambdaTrace

    def format(self):
        stack = stack_trace_from_frames(
            stack_summary=traceback.extract_tb(self.exception.__traceback__)
        )

        def gen_lambda_stack():
            yield "Lambda Traceback:\n"
            yield self.lambda_trace.format()
            yield "\n"
            yield stack.format(self.lambda_trace.stacks[-1].package_root)
            yield "\n"
            yield str(self.exception)

        return "".join(gen_lambda_stack())


def capture_lambda_trace_error(
    exception: Exception,
    lambda_trace: LambdaTrace,
):
    stack = stack_trace_from_frames(
        stack_summary=traceback.extract_tb(exception.__traceback__)
    )

    if stack.frames[-1].filename.startswith(lambda_trace.stacks[-1].package_root):
        raise exception

    return LambdaTraceError(
        exception=exception,
        lambda_trace=lambda_trace,
    )


# def format_lambda_trace(
#     exception: Exception,
#     lambda_stack: LambdaTrace,
# ) -> str:
#     stack = stack_trace_from_frames(
#         stack_summary=traceback.extract_tb(exception.__traceback__)
#     )
#
#     def gen_lambda_stack():
#         yield "Lambda Traceback:\n"
#         yield lambda_stack.format()
#         yield "\n"
#         yield stack.format(lambda_stack.stacks[-1].package_root)
#
#     return "".join(gen_lambda_stack())
#
