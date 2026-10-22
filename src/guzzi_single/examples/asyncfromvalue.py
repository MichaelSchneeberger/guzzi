
from guzzi_lambdatrace.typing import LambdaTraceError
import guzzi_single as gs

async def gen_error():
    _ = await gs.from_value("hello 1")
    for _ in range(2):
        v2 = await gs.from_value("hello 2")
        v3 = await gs.from_value("hello 3")
        print((v2, v3))
    # raise Exception("velo exception")
    return gs.from_value("hello 3")

source = gen_error()

result = gs.run_async(source)

match result:
    case LambdaTraceError():
        print(result.format())
    case _:
        print(result)
