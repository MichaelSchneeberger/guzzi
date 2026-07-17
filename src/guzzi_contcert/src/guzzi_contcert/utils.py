from dataclasses import dataclass
import traceback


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


def format_traceback(
    msg: str,
) -> str:
    stack = capture_stack_summary(index=1)

    def gen_lambda_stack():
        yield "Traceback:"
        yield stack.format()
        yield msg

    return "\n".join(gen_lambda_stack())



def format_paired_traceback(
    msg: str,
    stack: StackSummary,
) -> str:
    second = capture_stack_summary(index=1)

    def gen_lambda_stack():
        yield "Paired Traceback (creation -> failure):"
        yield ""
        yield "Object created at:"
        yield stack.format()
        yield ""
        yield "Exception raised at:"
        yield second.format()
        yield ""
        yield msg

    return "\n".join(gen_lambda_stack())
