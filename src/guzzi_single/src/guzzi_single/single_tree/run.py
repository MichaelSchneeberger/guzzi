from collections.abc import Coroutine
import logging
from logging import Logger
from typing import Generator, cast, override

from guzzi_reactive_primitives import init_item_scheduler
from guzzi_reactive_primitives.typing import BaseState, BaseSubscribeArgs

from guzzi_contcert import init_contcert_logger
from guzzi_contcert.errors import ErrorTrace
from guzzi_contcert.typing import ContCert

from guzzi_lambdatrace import capture_lambda_frame, init_empty_lambda_trace
from guzzi_lambdatrace.typing import LambdaTrace
import guzzi_scheduler as gs

from guzzi_single.single_tree.notifications import Notification, OnError, OnSuccess
from guzzi_single.single_tree.node import SingleNode
from guzzi_single.single_tree.observer import Observer
from guzzi_single.single_tree.state import StateImpl
from guzzi_single.single_tree.subscribe_args import SubscribeArgsImpl


# def convert_async[R](
#     coro: Coroutine[R, None, None],
# ) -> R:
#     """Event loop/runner that executes a coroutine containing StateMonad computations."""
#
#     # iterator = coro.__await__()
#
#     iterator = cast(
#         Generator[R, None, None],
#         coro.__await__(),
#     )
#
#     monad: R = iterator.send(None)
#
#     def fn(val_to_send):
#         try:
#             # print(iterator)
#             monad = iterator.send(val_to_send)
#
#         except StopIteration as exc:
#             # The coroutine hit a 'return' statement
#             final_monad = exc.value
#             return final_monad
#
#         # @wraps(monad.flat_map)(coro)
#         return monad.flat_map(fn)
#
#     return monad.flat_map(fn)


# def run_async[U, E](
#     coro: Coroutine[None, None, SingleNode[BaseState, BaseSubscribeArgs, U, E]],
#     async_index: int | None = None,
#     error_logger: Logger | None = None,
# ) -> U | E:
#     # single_source = convert_async(source)
#
#     iterator = coro.__await__()
#
#     monad = iterator.send(None)
#
#     def fn(val_to_send):
#         try:
#             # print(iterator)
#             monad = iterator.send(val_to_send)
#
#         except StopIteration as exc:
#             # The coroutine hit a 'return' statement
#             final_monad = exc.value
#             return final_monad
#
#         # @wraps(monad.flat_map)(coro)
#         return monad.flat_map(fn)
#
#     return run(
#         source=monad.flat_map(fn),
#         async_index=async_index,
#         error_logger=error_logger,
#     )


def run[S: BaseState, A: BaseSubscribeArgs, U, E](
    source: SingleNode[S, A, U, E],
    async_index: int | None = None,
    error_logger: Logger | None = None,
    lambda_stack: LambdaTrace | None = None,
) -> U | E:

    if lambda_stack is None:
        lambda_stack = init_empty_lambda_trace()
        lambda_stack = lambda_stack.append(capture_lambda_frame(index=1))

    if async_index is None:
        async_index = 1

    if error_logger is None:
        error_logger = logging.getLogger("LambdaTrace")
        error_logger.setLevel(logging.DEBUG)
    contcert_logger = init_contcert_logger(error_logger)

    scheduler = gs.init_contained_event_loop_scheduler(
        error_logger=error_logger,
        async_index=async_index,
    )
    trampoline = gs.init_trampoline(error_logger=error_logger)

    virtual_count = 1

    received_item: list[U] = []
    received_exception: list[E] = []

    class MainObserver(Observer[U, E]):
        @override
        def notify(self, notification: Notification[U, E]) -> ContCert:
            match notification:
                case OnSuccess():
                    received_item.append(notification.p_item)

                case OnError():
                    received_exception.append(notification.p_exception)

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
        # task_counter=0,
        arg_count=0,
    )

    state = source.discover(state)
    state = source.assign(
        state, args
    )

    def scheduler_callable():

        def trampoline_callable() -> ContCert:
            _, result = source.subscribe(
                state=state,
                observer=MainObserver(),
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

    task = gs.init_task(
        callable=scheduler_callable,
        virtual_count=virtual_count,
        async_index=async_index,
        cancellation=None,
    )

    _ = scheduler.run(
        task=task,
    )

    if received_exception:
        return received_exception[0]

    return received_item[0]
