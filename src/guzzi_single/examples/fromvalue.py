from collections.abc import Generator
from guzzi_do import do
from guzzi_lambdatrace.typing import LambdaTraceError
import guzzi_single as gs
from guzzi_single.abc import Single
from guzzi_single.typing import BaseState, BaseSubscribeArgs

@do()
def gen_error() -> Generator[None, None, Single[BaseState, BaseSubscribeArgs, str, LambdaTraceError]]:
# def gen_error() -> Generator[None, None, str]:
    _ = yield from gs.from_value("hello 1")
    _ = yield from gs.from_value("hello 2")
    raise Exception("velo exception")
    return gs.from_value("hello 3")

source = gen_error()

result = gs.run(source)

match result:
    case LambdaTraceError():
        print(result.format())
    case _:
        print(result)


# source = init_from_value("hello", stacks=tuple())
# result = run(source)

# def func2(_):
#     raise Exception("velo exception")
#
# def func1(_):
#     return init_flat_map(gs.from_value("hello"), func2)
#
# source = init_flat_map(gs.from_value("hello"), func1)
