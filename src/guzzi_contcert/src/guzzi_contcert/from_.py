from collections.abc import Iterable
from logging import Logger

from guzzi_contcert.utils import format_traceback
from guzzi_contcert.atomic_contcert import init_atomic_contcert
from guzzi_contcert.contcert import ContCert

def merge(
    certs: Iterable[ContCert],
    lambda_trace_logger: Logger,
) -> ContCert:

    first, *_ = certs

    # assert sum(partition) == cert.p_virtual_count
    if not all(cert.p_async_index == first.p_async_index for cert in certs):
        error_msg = f"The async_index do not match {certs}."
        tb = format_traceback(
            msg=error_msg,
        )
        lambda_trace_logger.error(tb)
        raise Exception(error_msg)

    def gen_virtual_count():
        for cert in certs:
            cert.consume(
                virtual_count=cert.p_virtual_count,
                async_index=cert.p_async_index,
                lambda_trace_logger=lambda_trace_logger,
            )

            yield cert.p_virtual_count

    virtual_count = sum(gen_virtual_count())

    return init_atomic_contcert(
        virtual_count=virtual_count,
        async_index=first.p_async_index,
    )

