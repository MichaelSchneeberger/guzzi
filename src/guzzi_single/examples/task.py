from collections.abc import Generator
from guzzi_do import do
from guzzi_lambdatrace.typing import LambdaTraceError
import guzzi_single as gs
from guzzi_single.abc import Single
from guzzi_single.typing import BaseState, BaseSubscribeArgs

@do()
def run_task_1():
    yield from gs.sleep(1)
    return gs.from_value("hello 1")

@do()
def gen_error() -> Generator[None, None, Single[BaseState, BaseSubscribeArgs, str, LambdaTraceError]]:
    task_1 = yield from gs.create_task(async_index=2, source=run_task_1())
    task_2 = yield from gs.create_task(async_index=2, source=gs.from_value("hello 2"))
    v1 = yield from task_1
    v2 = yield from task_2
    return gs.from_value((v1, v2))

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
