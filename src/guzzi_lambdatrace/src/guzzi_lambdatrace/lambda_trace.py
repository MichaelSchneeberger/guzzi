import ast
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
            f'  File "{self.filename}", line {self.lineno}\n'  # , in {self.name}\n'
            + f"    {self.line}"
        )


@dataclass(frozen=True)
class StackTrace:
    frames: tuple[StackFrame, ...]

    def format(self, path: str | None):  # , func_name: str | None):
        def gen_stack_lines():
            for frame in self.frames[::-1]:
                if path is not None and frame.filename.startswith(path):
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
    # file_path: str

    def format(self, path: str | None, next_frame: StackFrame | None):
        if next_frame:
            frame = self.stack.frames[-1]
            if frame.filename == next_frame.filename:
                this_func_name = find_function_at_line(frame.filename, frame.lineno)
                next_func_name = find_function_at_line(
                    next_frame.filename, next_frame.lineno
                )
                if this_func_name == next_func_name:
                    return ""

        return self.stack.format(path)


def find_function_at_line(file_path, target_line):
    with open(file_path, "r", encoding="utf-8") as f:
        tree = ast.parse(f.read(), filename=file_path)

    containing_function = None

    # Walk through the AST to find function definitions
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            # Check if the node has line number attributes
            if hasattr(node, "lineno") and hasattr(node, "end_lineno"):
                # Check if the target line falls within the function's range
                if node.lineno <= target_line <= node.end_lineno:
                    # Keep track, prioritizing inner-most functions (or update as needed)
                    containing_function = node.name

    return containing_function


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
    # last_frame = stack.frames[-1]
    # function_name = find_function_at_line(last_frame.filename, last_frame.lineno)

    return LambdaFrame(
        package_root=str(package_root),
        stack=stack,
        # func_name=function_name,
        # file_path=last_frame.filename,
    )


@dataclass(frozen=True)
class LambdaTrace:
    stacks: tuple[LambdaFrame, ...]

    def format(self, next_frame: StackFrame):
        def gen_trace_stack_lines():
            package_root = None
            _next_frame: StackFrame | None = None
            for idx, lambda_frame in enumerate(self.stacks):
                if idx == len(self.stacks) - 1:
                    _next_frame = next_frame
                else:
                    _next_frame = self.stacks[idx + 1].stack.frames[-1]

                stack_format = lambda_frame.format(package_root, _next_frame)
                if stack_format:
                    yield stack_format
                    yield "  ~~~~~~"
                package_root = lambda_frame.package_root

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
        exception_trace = stack.format(self.lambda_trace.stacks[-1].package_root)
        lambda_trace = self.lambda_trace.format(stack.frames[-1])

        def gen_lambda_stack():
            yield "Lambda Traceback:\n"
            yield f"{lambda_trace}\n" if lambda_trace else ""
            yield f"{exception_trace}\n"
            yield f"Exception: {self.exception}"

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
