
from collections.abc import Generator
from guzzi_do import do
from guzzi_lambdatrace.typing import LambdaTraceError
import guzzi_single as gs
from guzzi_single.abc import Single
from guzzi_single.typing import BaseState, BaseSubscribeArgs

async def gen_error():
    _ = await gs.from_value("hello 1")
    _ = await gs.from_value("hello 2")
    _ = await gs.from_value("hello 2")
    raise Exception("velo exception")
    return gs.from_value("hello 3")

source = gen_error()

result = gs.run_async(source)

match result:
    case LambdaTraceError():
        print(result.format())
    case _:
        print(result)
