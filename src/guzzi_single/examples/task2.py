from collections.abc import Generator
from guzzi_do import do
from guzzi_lambdatrace.typing import LambdaTraceError
import guzzi_single as gs
from guzzi_single.abc import Single
from guzzi_single.typing import BaseState, BaseSubscribeArgs

@do()
def gen_task(val) -> Generator[None, None, Single[BaseState, BaseSubscribeArgs, str, LambdaTraceError]]:
    # mutex = yield from gs.create_mutex(initial=1)
    yield from gs.sleep(1)
    return gs.from_value(val)


@do()
def gen_setup() -> Generator[None, None, Single[BaseState, BaseSubscribeArgs, str, LambdaTraceError]]:
    mutex = yield from gs.create_mutex(initial=1)
    t1 = yield from gs.create_task(1, gen_task(1))
    t2 = yield from gs.create_task(2, gen_task(2))
    v1 = yield from t1
    v2 = yield from t2
    return gs.from_value((v1, v2))

source = gen_setup()

result = gs.run(source)

match result:
    case LambdaTraceError():
        print(result.format())
    case _:
        print(result)

