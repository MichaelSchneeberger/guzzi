import logging
from guzzi_contcert import capture_stack_summary
from guzzi_contcert.errors import ErrorTrace
import guzzi_scheduler as gs

error_logger = logging.getLogger()

s = gs.init_contained_trampoline(error_logger=error_logger, async_index=0)


def callable():
    print("execute task")
    match cert := s.acquire_certificate(
        virtual_count=1,
    ):
        case ErrorTrace():
            raise Exception("Unexpected Error")
        case _:
            pass
    print(cert)

    # Force the consumption of the Continuation Certificate by calling the `consume` method.
    # This will result in error when returning the consumed certificate back to the scheduler.
    _ = cert.consume(
        virtual_count=1, async_index=0,
        stack=capture_stack_summary(),
    )

    return cert


task = gs.init_task(
    callable=callable,
    virtual_count=1,
    async_index=0,
    cancellation=None,
)

_ = s.run(
    task,
)
