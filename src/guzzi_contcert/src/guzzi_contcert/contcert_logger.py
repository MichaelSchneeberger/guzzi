from dataclasses import dataclass
from logging import Logger

from guzzi_common.error_trace import capture_error_trace

from guzzi_contcert import init_atomic_contcert
from guzzi_contcert.contcert import ContCert


@dataclass
class ContCertLogger:
    underlying: Logger

    def error(self, msg: str, virtual_count: int, async_index: int) -> ContCert:
        # stack=capture_error_trace(msg)
        # self.underlying.error(stack.format())
        self.underlying.error(msg)
        return init_atomic_contcert(
            virtual_count=virtual_count, async_index=async_index
        )


def init_contcert_logger(underlying: Logger):
    return ContCertLogger(underlying=underlying)
