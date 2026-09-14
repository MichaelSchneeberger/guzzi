from collections.abc import Generator
from guzzi_do import do
from guzzi_lambdatrace.typing import LambdaTraceError
import guzzi_single as gs
from guzzi_single.abc import Single
from guzzi_single.typing import BaseState, BaseSubscribeArgs

@do()
def gen_error() -> Generator[None, None, Single[BaseState, BaseSubscribeArgs, str, LambdaTraceError]]:
    task = yield from gs.create_task(gs.from_value("hello 1"))
    _ = yield from gs.from_value("hello 2")
    v = yield from task
    return gs.from_value(v)

source = gen_error()

result = gs.run(source)

match result:
    case LambdaTraceError():
        print(result.format())
    case _:
        print(result)


# async def create():
#     # start the task
#     task1 = await source.create_task()
#
#     # do something else
#     # ...
#
#     # task1 remembers the value in case that the source has already completed
#     result = await task1
