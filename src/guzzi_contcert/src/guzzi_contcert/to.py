from logging import Logger

from guzzi_contcert.error_trace import ErrorTrace, capture_single_error_trace

from guzzi_contcert.atomic_contcert import init_atomic_contcert, init_empty_contcert
from guzzi_contcert.contcert import ContCert


def split(
    cert: ContCert,
    partition: tuple[int, ...],
) -> tuple[ContCert, ...] | ErrorTrace:

    # assert sum(partition) == cert.p_virtual_count
    if sum(partition) != cert.p_virtual_count:
        error_msg = f"The partition {partition} does not match the certificate's count {cert.p_virtual_count}."
        tb = capture_single_error_trace(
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
        tb = capture_single_error_trace(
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
