from collections.abc import Iterable
from logging import Logger

from guzzi_contcert.error_trace import ErrorTrace, capture_single_error_trace
from guzzi_contcert.atomic_contcert import init_atomic_contcert
from guzzi_contcert.contcert import ContCert


def merge(
    certs: Iterable[ContCert],
    # lambda_trace_logger: Logger,
) -> ContCert | ErrorTrace:

    first, *_ = certs

    if not all(cert.p_async_index == first.p_async_index for cert in certs):
        error_msg = f"The async_index do not match {certs}."
        tb = capture_single_error_trace(
            msg=error_msg,
        )
        # lambda_trace_logger.error(tb.format())
        return tb

    def gen_virtual_count():
        for cert in certs:
            match result := cert.consume(
                virtual_count=cert.p_virtual_count,
                async_index=cert.p_async_index,
                # lambda_trace_logger=lambda_trace_logger,
            ):
                case ErrorTrace():
                    return result
                case _:
                    yield cert.p_virtual_count

    virtual_count = sum(gen_virtual_count())

    return init_atomic_contcert(
        virtual_count=virtual_count,
        async_index=first.p_async_index,
    )
