from collections.abc import Coroutine
from dataclasses import dataclass
import logging
from logging import Logger
from typing import override

from guzzi_reactive_primitives import init_item_scheduler

from guzzi_contcert import init_contcert_logger
from guzzi_contcert.errors import ErrorTrace
from guzzi_contcert.typing import ContCert

from guzzi_lambdatrace import init_empty_lambda_trace
import guzzi_scheduler as gs

from guzzi_single.single_tree.fan_out.mutex.subscribe_args import MutexSubscribeArgsImpl
from guzzi_single.single_tree.fan_out.share import ShareSingleStateImpl
from guzzi_single.single_tree.fan_out.task.subscribe_args import TaskSubscribeArgsImpl
from guzzi_single.single_tree.notifications import Notification, OnError, OnSuccess
from guzzi_single.single_tree.base_state import BaseState, BaseStateImpl
from guzzi_single.single_tree.node import SingleNode
from guzzi_single.single_tree.observer import Observer
from guzzi_single.single_tree.base_subscribe_args import (
    BaseSubscribeArgs,
    BaseSubscribeArgsImpl,
)


@dataclass(frozen=True)
class SubscribeArgsImpl(
    MutexSubscribeArgsImpl, TaskSubscribeArgsImpl, BaseSubscribeArgsImpl
):
    pass


@dataclass(frozen=True)
class StateImpl(ShareSingleStateImpl, BaseStateImpl):
    pass


def convert_async[R](
    coro: Coroutine[None, None, R],
) -> R:
    """Event loop/runner that executes a coroutine containing StateMonad computations."""
    # print('convert_async')
    iterator = coro.__await__()

    monad = iterator.send(None)

    def fn(val_to_send):
        try:
            # print(iterator)
            monad = iterator.send(val_to_send)

        except StopIteration as exc:
            # The coroutine hit a 'return' statement
            final_monad = exc.value
            return final_monad

        # @wraps(monad.flat_map)(coro)
        return monad.flat_map(fn)

    return monad.flat_map(fn)


def run_async[U, E](
    coro: Coroutine[None, None, SingleNode[BaseState, BaseSubscribeArgs, U, E]],
    async_index: int | None = None,
    error_logger: Logger | None = None,
) -> U | E:
    # single_source = convert_async(source)

    iterator = coro.__await__()

    monad = iterator.send(None)

    def fn(val_to_send):
        try:
            # print(iterator)
            monad = iterator.send(val_to_send)

        except StopIteration as exc:
            # The coroutine hit a 'return' statement
            final_monad = exc.value
            return final_monad

        # @wraps(monad.flat_map)(coro)
        return monad.flat_map(fn)

    return run(
        source=monad.flat_map(fn),
        async_index=async_index,
        error_logger=error_logger,
    )


def run[U, E](
    source: SingleNode[BaseState, BaseSubscribeArgs, U, E],
    async_index: int | None = None,
    error_logger: Logger | None = None,
) -> U | E:

    if async_index is None:
        async_index = 1

    if error_logger is None:
        error_logger = logging.getLogger("LambdaTrace")
        error_logger.setLevel(logging.DEBUG)

    scheduler = gs.init_contained_event_loop_scheduler(
        error_logger=error_logger,
        async_index=async_index,
    )
    trampoline = gs.init_trampoline(error_logger=error_logger)

    virtual_count = 1

    received_item: list[U] = []
    received_exception: list[Exception] = []

    class MainObserver(Observer[U, E]):
        @override
        def notify(self, notification: Notification[U, E]) -> ContCert:
            match notification:
                case OnSuccess():
                    received_item.append(notification.p_item)

                case OnError():
                    received_exception.append(notification.p_exception)

            scheduler.stop()
            match result := scheduler.acquire_certificate(
                virtual_count=virtual_count,
            ):
                case ErrorTrace():
                    raise Exception(result.format())
                case _:
                    return result

    contcert_logger = init_contcert_logger(error_logger)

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

    state = source.discover(state)
    # print(state)
    state = source.assign(state, virtual_count=virtual_count, async_index=async_index)

    def scheduler_callable():

        def trampoline_callable() -> ContCert:
            _, result = source.subscribe(
                state=state,
                observer=MainObserver(),
                args=SubscribeArgsImpl(
                    virtual_count=virtual_count,
                    async_index=async_index,
                    lambda_stack=init_empty_lambda_trace(),
                    scheduler=scheduler,
                    task_observers={},
                    mutexes={},
                ),
            )

            return result.certificate

        task = gs.init_task(
            callable=trampoline_callable,
            virtual_count=virtual_count,
            async_index=async_index,
            cancellation=None,
        )

        return trampoline.run(task=task)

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
