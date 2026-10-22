from dataclasses import dataclass

from guzzi_lambdatrace.typing import LambdaTraceError


@dataclass
class UnexpectedError:
    """
    Internal runtime error

    This error is raised when there is not fallback
    available that recovers the error. Instead, an
    error is generated that is propagated via an OnError
    notfication.
    """

    msg: str

type SingleError = LambdaTraceError | UnexpectedError
