from collections.abc import Iterable

from guzzi_common.error_trace import capture_error_trace
from guzzi_common.typing import ErrorTrace

from guzzi_contcert.atomic_contcert import init_atomic_contcert
from guzzi_contcert.contcert import ContCert
from guzzi_contcert.contcert_logger import ContCertLogger


def merge(
    certs: Iterable[ContCert],
) -> ContCert | ErrorTrace:

    first, *_ = certs

    if not all(cert.p_async_index == first.p_async_index for cert in certs):
        error_msg = f"The async_index do not match {certs}."
        tb = capture_error_trace(
            msg=error_msg,
        )
        return tb

    def gen_virtual_count():
        for cert in certs:
            match result := cert.consume(
                virtual_count=cert.p_virtual_count,
                async_index=cert.p_async_index,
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


def merge_with_error_logger(
    certs: Iterable[ContCert],
    logger: ContCertLogger,
    virtual_count: int,
    async_index: int,
) -> ContCert:
    match merge(
        certs=certs,
    ):
        case ContCert() as cert:
            return cert

        case ErrorTrace() as error:
            return logger.error(
                msg=error.format(),
                virtual_count=virtual_count,
                async_index=async_index,
            )
