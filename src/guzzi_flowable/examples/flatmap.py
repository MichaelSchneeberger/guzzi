from guzzi_common.abc import Err, Ok
from guzzi_do import do

from guzzi_lambdatrace.typing import LambdaTraceError
import guzzi_single as gs

import guzzi_flowable as gf
from guzzi_flowable import create, on_completed, on_next, run


@do()
def gen_create(x):
    yield from gf.on_next(x+1)
    yield from gs.sleep(0.1)
    yield from gf.on_next(x+2)
    yield from gs.sleep(0.2)
    return gf.on_completed()


@do()
def gen_source():
    x = yield from gf.create(gen_create(0))
    return gf.create(gen_create(x))


source = gen_source()

# print(next(source))

result = run(source)

match result:
    case Ok(result):
        print(result)

    case Err(LambdaTraceError() as error):
        print(error.format())

    case Err(error_msg):
        print(error_msg)
