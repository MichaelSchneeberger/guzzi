from guzzi_common.error_trace import capture_error_trace
from guzzi_common.typing import ErrorTrace
from guzzi_contcert.atomic_contcert import init_atomic_contcert, init_empty_contcert
from guzzi_contcert.contcert import ContCert
from guzzi_contcert.contcert_logger import ContCertLogger


def split(
    cert: ContCert,
    partition: tuple[int, ...],
) -> tuple[ContCert, ...] | ErrorTrace:

    # assert sum(partition) == cert.p_virtual_count
    if sum(partition) != cert.p_virtual_count:
        error_msg = f"The partition {partition} does not match the certificate's count {cert.p_virtual_count}."
        tb = capture_error_trace(
            error_msg,
        )
        return tb

    match result := cert.consume(
        virtual_count=cert.p_virtual_count,
        async_index=cert.p_async_index,
    ):
        case ErrorTrace():
            return result
        case _:
            pass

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
) -> tuple[ContCert, ContCert] | ErrorTrace:

    if virtual_count == cert.p_virtual_count:
        return cert, init_empty_contcert(async_index=cert.p_async_index)

    if cert.p_virtual_count < virtual_count:
        error_msg = f"The requested virtual count {virtual_count} exceeds certified virtual count {cert.p_virtual_count}."
        tb = capture_error_trace(
            error_msg,
        )
        return tb

    match result := split(
        cert=cert,
        partition=(virtual_count, cert.p_virtual_count - virtual_count),
    ):
        case ErrorTrace():
            return result
        case _:
            return result[0], result[1]


def take_with_error_logger(
    cert: ContCert,
    virtual_count: int,
    logger: ContCertLogger,
    total_virtual_count: int,
    async_index: int,
) -> tuple[ContCert, ContCert]:
    result = take(
        cert=cert,
        virtual_count=virtual_count,
    )
    match result:
        case (ContCert(), ContCert()):
            return result

        case ErrorTrace() as error:
            cert = logger.error(
                msg=error.format(),
                virtual_count=total_virtual_count,
                async_index=async_index,
            )
            return take_with_error_logger(cert, virtual_count, logger, total_virtual_count, async_index)
