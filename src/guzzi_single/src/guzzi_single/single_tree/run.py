from dataclasses import dataclass, replace
import logging
from logging import Logger
from typing import Self, override

from guzzi_contcert.errors import ErrorTrace
from guzzi_contcert.typing import ContCert

from guzzi_lambdatrace import init_empty_lambda_trace
import guzzi_scheduler as gs
from guzzi_scheduler.typing import (
    ContainedEventLoopScheduler,
    LoopLikeScheduler,
    Scheduler,
)

from guzzi_single.single_tree.notifications import Notification, OnError, OnSuccess
from guzzi_single.single_tree.base_state import BaseState, BaseStateImpl
from guzzi_single.single_tree.node import SingleNode
from guzzi_single.single_tree.observer import Observer
from guzzi_single.single_tree.base_subscribe_args import BaseSubscribeArgs, init_subscribe_args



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
    trampoline = gs.init_trampoline(
        error_logger=error_logger,
    )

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

    state = BaseStateImpl(
        error_logger=error_logger,
        default_scheduler=scheduler,
        item_scheduler=scheduler,
    )

    def scheduler_callable():

        def trampoline_callable() -> ContCert:
            _, result = source.subscribe(
                state=state,
                observer=MainObserver(),
                args=init_subscribe_args(
                    virtual_count=virtual_count,
                    async_index=async_index,
                    lambda_stack=init_empty_lambda_trace(),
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
