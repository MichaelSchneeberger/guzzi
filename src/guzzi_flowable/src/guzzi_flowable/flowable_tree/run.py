from dataclasses import dataclass
from logging import Logger
import logging
from typing import override

from guzzi_common import init_err, init_ok
from guzzi_common.typing import Result

from guzzi_flowable.flowable_tree.request_notifications import init_request_next
from guzzi_flowable.flowable_tree.state import State, StateImpl
from guzzi_flowable.flowable_tree.subscribe_args import SubscribeArgs, SubscribeArgsImpl
from guzzi_lambdatrace import capture_lambda_frame, init_empty_lambda_trace
from guzzi_lambdatrace.typing import LambdaTrace
from guzzi_contcert import init_contcert_logger
from guzzi_contcert.errors import ErrorTrace
from guzzi_contcert.typing import ContCert
import guzzi_scheduler as gs
from guzzi_reactive_primitives import init_item_scheduler

from guzzi_flowable.flowable_tree.notifications import (
    Notification,
    OnCompleted,
    OnError,
    OnNext,
    OnNextAndComplete,
)
from guzzi_flowable.flowable_tree.observer import Observer
from guzzi_flowable.flowable_tree.node import FlowableNode


type S = State
type A = SubscribeArgs

def run[U, E](
    source: FlowableNode[S, A, U, E],
    async_index: int | None = None,
    error_logger: Logger | None = None,
    lambda_stack: LambdaTrace | None = None,
) -> Result[list[U], E]:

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

    @dataclass()
    class MainObserver(Observer[U, E]):
        received_items: list[U]
        received_exception: E | None
        is_completed: bool

        @override
        def notify(
            self,
            notification: Notification[U, E],
        ) -> ContCert:
            match notification:
                case OnNext():
                    self.received_items.append(notification.p_item)
                    return notification.p_observer.notify(
                        init_request_next(
                            item_scheduler=notification.p_item_scheduler,
                        )
                    )

                case _:
                    match notification:
                        case OnNextAndComplete():
                            self.received_items.append(notification.p_item)

                        case OnCompleted():
                            pass

                        case OnError():
                            self.received_exception = notification.p_exception

                    self.is_completed = True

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

    observer = MainObserver(
        received_items=[],
        received_exception=None,
        is_completed=False,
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
    )

    args = SubscribeArgsImpl(
        virtual_count=virtual_count,
        async_index=async_index,
        lambda_stack=lambda_stack,
        scheduler=scheduler,
    )

    state = source.discover(state)
    state = source.assign(state, args)

    def scheduler_callable():

        def trampoline_callable() -> ContCert:
            _, result = source.unsafe_subscribe(
                state=state,
                observer=observer,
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

    if observer.received_exception is not None:
        return init_err(observer.received_exception)

    return init_ok(observer.received_items)

    # match main_observer.result:
    #     case None:
    #         raise Exception("Not good")
    #
    #     case _:
    #         return main_observer.result

    # def schedule_task():
    #     def trampoline_task():
    #         state = init_state(
    #             subscription_trampoline=subscribe_trampoline,
    #             # scheduler=scheduler,
    #         )
    #
    #         return subscribe_single_sink(
    #             source=source,
    #             args=init_subscribe_args(
    #                 observer=observer,
    #                 virtual_count=1,
    #                 scheduler=scheduler,
    #             ),
    #             state=state,
    #             connections=connections,
    #         )
    #
    #     # return result.certificate
    #
    #     return subscribe_trampoline.run(trampoline_task, virtual_count=1)
    #
    # scheduler.run(schedule_task, virtual_count=1, cancellation=None)

    # state = StateImpl(
    #     # min_subscription_async_index=0,
    #     lambda_trace_logger=lambda_trace_logger,
    #     default_scheduler=scheduler,
    #     item_scheduler=scheduler,
    #     # rxbp_observer=None,
    #     share_flowable_count={},
    #     share_virtual_count={},
    #     share_observers={},
    #     min_async_index={},
    #     async_index={},
    #     # async_share_observers_lock=Lock(),
    #     # async_share_observers={},
    # )
    #
    # # state = source.discover(state)
    #
    # # async_index = state.min_subscription_context
    #
    # def scheduler_callable():
    #
    #     def trampoline_callable() -> ContCert:
    #         args = SubscribeArgsImpl(
    #             scheduler=scheduler,
    #             virtual_count=virtual_count,
    #             async_index=async_index,
    #             async_share_observers={},
    #         )
    #
    #         _, result = subscribe_single_sink(
    #             source=source,
    #             state=state,
    #             observer=observer,
    #             args=args,
    #         )
    #
    #         return result.certificate
    #
    #     task = contcert.init_task(
    #         callable=trampoline_callable,
    #         virtual_count=virtual_count,
    #         async_index=async_index,
    #         cancellation=None,
    #     )
    #     return trampoline.run(task=task, stacks=tuple())
    #
    # task = contcert.init_task(
    #     callable=scheduler_callable,
    #     virtual_count=virtual_count,
    #     async_index=async_index,
    #     cancellation=None,
    # )
    #
    # _ = scheduler.run(
    #     task=task,
    # )
    #
    # assert observer.is_completed
    #
    # if observer.received_exception:
    #     raise observer.received_exception
    #
    # return observer.received_items
