
from logging import Logger

from guzzi_contcert.utils import format_traceback

from guzzi_contcert.atomic_contcert import init_atomic_contcert
from guzzi_contcert.contcert import ContCert


def split(
    cert: ContCert,
    partition: tuple[int, ...],
    lambda_trace_logger: Logger,
) -> tuple[ContCert, ...]:

    # assert sum(partition) == cert.p_virtual_count
    if sum(partition) != cert.p_virtual_count:
        error_msg = f"The partition {partition} does not match the certificate's count {cert.p_virtual_count}."
        tb = format_traceback(
            error_msg,
        )
        lambda_trace_logger.error(tb)
        raise Exception(error_msg)

    cert.consume(
        virtual_count=cert.p_virtual_count,
        async_index=cert.p_async_index,
        lambda_trace_logger=lambda_trace_logger,
    )

    def gen_certificates():
        for count in partition:
            yield init_atomic_contcert(
                virtual_count=count,
                async_index=cert.p_async_index,
            )

    return tuple(gen_certificates())


def take(
    cert: ContCert,
    virtual_count: int,
    lambda_trace_logger: Logger,
) -> tuple[ContCert, ContCert]:


    if cert.p_virtual_count < virtual_count:
        error_msg = f"The requested virtual count {virtual_count} exceeds certified virtual count {cert.p_virtual_count}."
        tb = format_traceback(
            error_msg,
        )
        lambda_trace_logger.error(tb)
        raise Exception(error_msg)

    result = split(
        cert=cert,
        partition=(virtual_count, cert.p_virtual_count - virtual_count),
        lambda_trace_logger=lambda_trace_logger,
    )

    return result[0], result[1]

