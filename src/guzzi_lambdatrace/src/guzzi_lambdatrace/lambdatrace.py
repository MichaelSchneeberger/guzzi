import traceback

from dataclasses import dataclass


@dataclass(frozen=True)
class FrameSummary:
    filename: str
    lineno: int | None
    name: str
    line: str | None

    def format_frame(self) -> str:
        return f'  File "{self.filename}", line {self.lineno}\n    {self.line}'


@dataclass(frozen=True)
class StackSummary:
    name: str
    frames: tuple[FrameSummary, ...]

    def format_stack(self):
        def gen_traceback_lines():
            yield f"{self.name} (most recent call last):"

            for frame in self.frames:
                yield frame.format_frame()

        return "\n".join(gen_traceback_lines())


def capture_stack(
    name: str,
    index: int | None = None,
) -> StackSummary:
    if index is None:
        index = 0

    def gen_frames():
        # Slice call stack to exclude internal library wrappers:
        # 1. extract_stack
        # 2. capture_stack_trace
        for obj in traceback.extract_stack()[:-index - 3]:
            yield FrameSummary(
                filename=obj.filename,
                lineno=obj.lineno,
                name=obj.name,
                line=obj.line,
            )

    frames = tuple(gen_frames())

    return StackSummary(
        name=name,
        frames=frames,
    )


def capture_lambda_trace(
    name: str,
    stacks: tuple[StackSummary, ...] | None = None,
    index: int | None = None,
) -> tuple[StackSummary, ...]:
    if stacks is None:
        stacks = tuple()

    if index is None:
        index = 0

    # Increase index by one to remove capture_lambda_trace from the call stack
    current_stack = capture_stack(name=f'Lambda "{name}" Stacktrace', index=index + 1)

    return stacks + (current_stack,)


def format_lambda_traceback(
    stacks: tuple[StackSummary, ...],
    exception: Exception
) -> str:
    def gen_lambda_stack():
        for stack in stacks:
            yield stack.format_stack()

    lambda_trace = "\n".join(gen_lambda_stack())
    tb_string = "\n".join(traceback.format_exception(exception))
    return f"{lambda_trace}\n{tb_string}"
