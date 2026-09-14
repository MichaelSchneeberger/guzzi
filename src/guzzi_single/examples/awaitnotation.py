
from collections.abc import Generator
from guzzi_lambdatrace.typing import LambdaTraceError
import guzzi_single as gs
from guzzi_single.abc import Single
from guzzi_single.typing import BaseState, BaseSubscribeArgs

from collections.abc import Callable, Coroutine
from functools import wraps


def do[**P, R](
    func: Callable[P, Coroutine[None, None, R]],
) -> Callable[P, R]:
    @wraps(func)
    def wrapper(*args, **kwargs):
        """Event loop/runner that executes a coroutine containing StateMonad computations."""
        iterator = func(*args, **kwargs).__await__()

        monad = iterator.send(None)

        def fn(val_to_send):
            try:
                monad = iterator.send(val_to_send)
                return monad.flat_map(fn)

            except StopIteration as exc:
                # The coroutine hit a 'return' statement
                final_monad = exc.value
                return final_monad

        return monad.flat_map(fn)

    return wrapper

@do
async def gen_error():
# def gen_error() -> Generator[None, None, str]:
    print('gen_error')
    _ = await gs.from_value("hello 1")
    _ = await gs.from_value("hello 2")
    raise Exception("velo exception")
    return gs.from_value("hello 3")

source = gen_error()

print('run')

result = gs.run(source)

match result:
    case LambdaTraceError():
        print(result.format())
    case _:
        print(result)
