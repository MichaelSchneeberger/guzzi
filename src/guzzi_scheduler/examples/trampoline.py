import logging
import guzzi_scheduler as gs

lambda_trace_logger = logging.getLogger()

s = gs.init_contained_trampoline(lambda_trace_logger=lambda_trace_logger, async_index=0)


def callable():
    print("execute task")
    cert = s.acquire_certificate(
        virtual_count=1,
    )
    print(cert)

    # Force the consumption of the Continuation Certificate by calling the `consume` method.
    # This will result in error when returning the consumed certificate back to the scheduler.
    cert.consume(
        virtual_count=1, async_index=0, lambda_trace_logger=lambda_trace_logger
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
