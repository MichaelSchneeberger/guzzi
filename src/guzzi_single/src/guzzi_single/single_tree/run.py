

from dataclasses import dataclass, replace
import logging
from logging import Logger
from typing import Self, override

from guzzi_contcert.typing import ContCert

from guzzi_lambdatrace import init_empty_lambda_trace
import guzzi_scheduler as gs
from guzzi_scheduler.typing import ContainedEventLoopScheduler, LoopLikeScheduler, Scheduler

from guzzi_single.single_tree.notifications import Notification, OnError, OnSuccess
from guzzi_single.single_tree.state import State
from guzzi_single.single_tree.node import SingleNode
from guzzi_single.single_tree.observer import Observer
from guzzi_single.single_tree.subscribe_args import SubscribeArgs, init_subscribe_args


@dataclass
class StateImpl(State):
    item_scheduler: ContainedEventLoopScheduler
    default_scheduler: Scheduler
    lambda_trace_logger: Logger

    @property
    @override
    def p_item_scheduler(self) -> LoopLikeScheduler:
        return self.item_scheduler

    @property
    @override
    def p_default_scheduler(self) -> Scheduler:
        return self.default_scheduler

    @property
    @override
    def p_lambda_trace_logger(self) -> Logger:
        return self.lambda_trace_logger

    @override
    def update_item_scheduler(self, scheduler: LoopLikeScheduler) -> Self:
        return replace(self, item_scheduler=scheduler)

type E = Exception

def run[U](
    source: SingleNode[State, SubscribeArgs, U, E],
    async_index: int | None = None,
    lambda_trace_logger: Logger | None = None,
) -> U:
    if async_index is None:
        async_index = 1

    if lambda_trace_logger is None:
        lambda_trace_logger = logging.getLogger("LambdaTrace")
        lambda_trace_logger.setLevel(logging.DEBUG)

    scheduler = gs.init_contained_event_loop_scheduler(
        lambda_trace_logger=lambda_trace_logger,
        async_index=async_index,
    )
    trampoline = gs.init_trampoline(
        lambda_trace_logger=lambda_trace_logger,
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
                    scheduler.stop()
                    return scheduler.acquire_certificate(
                        virtual_count=virtual_count,
                    )

                case OnError():
                    received_exception.append(notification.p_exception)
                    scheduler.stop()
                    return scheduler.acquire_certificate(
                        virtual_count=virtual_count,
                    )

    state = StateImpl(
        lambda_trace_logger=lambda_trace_logger,
        default_scheduler=scheduler,
        item_scheduler=scheduler,
    )

    def scheduler_callable():

        def trampoline_callable():
            _, cert = source.subscribe(
                state=state,
                observer=MainObserver(),
                args=init_subscribe_args(
                    virtual_count=virtual_count,
                    async_index=async_index,
                    lambda_stack=init_empty_lambda_trace(),
                ),
            )

            return cert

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
        raise received_exception[0]

    return received_item[0]
