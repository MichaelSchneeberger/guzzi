from dataclasses import dataclass
import logging
from logging import Logger
from typing import override

from guzzi_common import init_err, init_ok
from guzzi_common.typing import Result
from guzzi_lambdatrace import capture_lambda_frame, init_empty_lambda_trace
from guzzi_lambdatrace.typing import LambdaTrace
from guzzi_contcert import init_contcert_logger
from guzzi_contcert.errors import ErrorTrace
from guzzi_contcert.typing import ContCert
from guzzi_reactive_primitives import init_item_scheduler

from guzzi_scheduler import init_contained_event_loop_scheduler, init_task, init_trampoline
from guzzi_single.single_tree.notifications import Notification, OnError, OnSuccess
from guzzi_single.single_tree.node import SingleNode
from guzzi_single.single_tree.observer import Observer
from guzzi_single.single_tree.state import State, StateImpl
from guzzi_single.single_tree.subscribe_args import SubscribeArgs, SubscribeArgsImpl


type S = State
type A = SubscribeArgs

def run[U, E](
    source: SingleNode[S, A, U, E],
    async_index: int | None = None,
    error_logger: Logger | None = None,
    lambda_stack: LambdaTrace | None = None,
) -> Result[U, E]:

    if lambda_stack is None:
        lambda_stack = init_empty_lambda_trace()
        lambda_stack = lambda_stack.append(capture_lambda_frame(index=1))

    if async_index is None:
        async_index = 1

    if error_logger is None:
        error_logger = logging.getLogger("LambdaTrace")
        error_logger.setLevel(logging.DEBUG)
    contcert_logger = init_contcert_logger(error_logger)

    scheduler = init_contained_event_loop_scheduler(
        error_logger=error_logger,
        async_index=async_index,
    )
    trampoline = init_trampoline(error_logger=error_logger)

    virtual_count = 1

    @dataclass()
    class MainObserver(Observer[U, E]):
        result: Result[U, E] | None

        @override
        def notify(self, notification: Notification[U, E]) -> ContCert:
            match notification:
                case OnSuccess():
                    self.result = init_ok(notification.p_item)

                case OnError():
                    self.result = init_err(notification.p_exception)

            match scheduler.stop():
                case None:
                    pass
                case ErrorTrace() as error:
                    error_logger.error(msg=error.format())

            match scheduler.acquire_certificate(
                virtual_count=virtual_count,
            ):
                case ContCert() as cert:
                    return cert
                case ErrorTrace() as error:
                    return contcert_logger.error(
                        msg=error.format(),
                        virtual_count=virtual_count,
                        async_index=async_index,
                    )

    main_observer = MainObserver(
        result=None,
    )

    state = StateImpl(
        contcert_logger=contcert_logger,
        error_logger=error_logger,
        default_scheduler=scheduler,
        item_scheduler=init_item_scheduler(
            scheduler=scheduler,
            trampoline=trampoline,
            contcert_logger=contcert_logger,
            error_logger=error_logger,
        ),
        discover={},
        assign={},
        share_single_observers={},
    )

    args = SubscribeArgsImpl(
        virtual_count=virtual_count,
        async_index=async_index,
        lambda_stack=lambda_stack,
        scheduler=scheduler,
        task_observers={},
        mutexes={},
        arg_count=0,
    )

    state = source.discover(state)
    state = source.assign(state, args)

    def scheduler_callable():

        def trampoline_callable() -> ContCert:
            _, result = source.subscribe(
                state=state,
                observer=main_observer,
                args=args,
            )

            return result.certificate

        task = gs.init_task(
            callable=trampoline_callable,
            virtual_count=virtual_count,
            async_index=async_index,
            cancellation=None,
        )

        match trampoline.run(task=task):
            case ContCert() as cert:
                return cert

            case ErrorTrace() as error:
                return contcert_logger.error(
                    msg=error.format(),
                    virtual_count=virtual_count,
                    async_index=async_index,
                )

    task = init_task(
        callable=scheduler_callable,
        virtual_count=virtual_count,
        async_index=async_index,
        cancellation=None,
    )

    _ = scheduler.run(
        task=task,
    )

    match main_observer.result:
        case None:
            raise Exception("Not good")

        case _:
            return main_observer.result
