
from guzzi_common.abc import Err, Ok
from guzzi_do import do

from guzzi_lambdatrace.typing import LambdaTraceError
import guzzi_single as gs

import guzzi_flowable as gf
from guzzi_flowable import create, on_completed, on_next, run

source = gf.from_value(3)

result = run(source)

match result:
    case Ok(result):
        print(result)

    case Err(LambdaTraceError() as error):
        print(error.format())

    case Err(error_msg):
        print(error_msg)
