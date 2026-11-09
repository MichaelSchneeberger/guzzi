from guzzi_common.abc import Err, Ok

from guzzi_lambdatrace.typing import LambdaTraceError

import guzzi_flowable as gf
from guzzi_flowable import run

source = gf.from_iterable(range(3))

result = run(source)

match result:
    case Ok(result):
        print(result)

    case Err(LambdaTraceError() as error):
        print(error.format())

    case Err(error_msg):
        print(error_msg)  # pyright: ignore[reportUnreachable]
