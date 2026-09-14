from collections.abc import Generator
from guzzi_do import do
from guzzi_lambdatrace.typing import LambdaTraceError
import guzzi_single as gs
from guzzi_single.abc import Single
from guzzi_single.typing import BaseState, BaseSubscribeArgs

@do()
def gen_task(mutex, name) -> Generator[None, None, Single[BaseState, BaseSubscribeArgs, str, LambdaTraceError]]:
    # mutex = yield from gs.create_mutex(initial=1)
    print(f'1 {name}')
    value = yield from gs.acquire(mutex)
    print(f'2 {name}')
    yield from gs.sleep(1)
    print(f'3 {name}')
    result = yield from gs.set_value(mutex=mutex, value=value+1)
    return gs.from_value(result)


@do()
def gen_setup() -> Generator[None, None, Single[BaseState, BaseSubscribeArgs, str, LambdaTraceError]]:
    mutex = yield from gs.create_mutex(initial=1, async_index=3)
    t1 = yield from gs.create_task(1, gen_task(mutex, 't1'))
    t2 = yield from gs.create_task(2, gen_task(mutex, 't2'))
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

