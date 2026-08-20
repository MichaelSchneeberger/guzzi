from logging import Logger
import guzzi_contcert
from guzzi_contcert.errors import ErrorTrace

logger= Logger(name="hello")

cert = guzzi_contcert.init_atomic_contcert(virtual_count=1, async_index=1)

result = cert.consume(virtual_count=1, async_index=1, stack=guzzi_contcert.capture_stack_summary())

match result:
    case ErrorTrace():
        pass

    case None:
        pass
