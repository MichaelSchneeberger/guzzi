from guzzi_common.abc import Err, Ok
from guzzi_do import do
from guzzi_lambdatrace.typing import LambdaTraceError
from guzzi_single import sleep

import guzzi_flowable as gf
from guzzi_flowable import create, on_completed, on_next, run


@do()
def gen_sequence():
    yield from on_next(1)
    yield from sleep(0.1)
    yield from on_next(2)
    yield from sleep(0.2)
    return on_completed()


source = gf.merge(
    (
        create(gen_sequence()),
        create(gen_sequence()),
    )
)

result = run(source)

match result:
    case Ok(result):
        print(result)

    case Err(LambdaTraceError() as error):
        print(error.format())

    case Err(error_msg):
        print(error_msg)
