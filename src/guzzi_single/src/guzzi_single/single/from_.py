from datetime import datetime
from typing import Never

from guzzi_lambdatrace import init_empty_lambda_stack
from guzzi_lambdatrace.typing import LambdaStackSummary
from guzzi_scheduler.typing import InstantScheduler, Scheduler, Trampoline

from guzzi_single.single_tree.operators.flat_map import init_flat_map
from guzzi_single.single_tree.node import SingleNode
from guzzi_single.single_tree.sources.get_default_scheduler import (
    init_get_default_scheduler,
)

# from guzzi_single.single_tree.sources.get_trampoline import init_get_trampoline
from guzzi_single.single_tree.sources.get_trampoline import init_get_trampoline
from guzzi_single.single_tree.sources.schedule import (
    init_schedule_absolute,
    init_schedule_on,
    init_schedule_relative,
)

# from guzzi_single.single_tree.sources.zip import Zip
from guzzi_single.single_tree.state import State
from guzzi_single.single_tree.sources.from_value import init_from_value
from guzzi_single.single_tree.subscribe_args import SubscribeArgs
from guzzi_single.single.single import Single, init_single


class from_value[S: State = State, A: SubscribeArgs = SubscribeArgs]:
    def __new__[U](
        cls,
        value: U,
        # stack: LambdaStackSummary | None = None,
    ) -> Single[S, A, U, Never]:
        # if stack is None:
        #     stack = init_empty_lambda_stack()

        return init_single(
            child=init_from_value(
                value=value,
                # stack=stack,
            ),
        )


class get_default_scheduler[S: State = State, A: SubscribeArgs = SubscribeArgs]:
    def __new__(
        cls,
    ) -> Single[S, A, Scheduler, Never]:
        return init_single(
            child=init_get_default_scheduler(),
        )


class get_trampoline[S: State = State, A: SubscribeArgs = SubscribeArgs]:
    def __new__(
            cls,
    ) -> Single[S, A, Trampoline, Never]:
        return init_single(
            child=init_get_trampoline(),
        )


def schedule_on[S: State, A: SubscribeArgs](
    scheduler: InstantScheduler,
) -> Single[S, A, InstantScheduler, Exception]:
    return init_single(
        init_schedule_on(
            scheduler=scheduler,
        )
    )


def sleep[S: State, A: SubscribeArgs, E](
    duetime: float,
) -> Single[S, A, Scheduler, Exception]:
    def schedule_relative(scheduler: Scheduler) -> SingleNode[S, A, Scheduler, Never]:
        return init_schedule_relative(
            duetime=duetime,
            scheduler=scheduler,
        )

    return init_single(
        child=init_flat_map(
            child=init_get_default_scheduler(),
            func=schedule_relative,
        )
    )


def schedule_relative[S: State, A: SubscribeArgs](
    duetime: float,
    scheduler: Scheduler,
) -> Single[S, A, Scheduler, Never]:
    return init_single(
        child=init_schedule_relative(
            duetime=duetime,
            scheduler=scheduler,
        )
    )


# def delay[S: State, A: SubscribeArgs, E](
#     duetime: float,
#     stack: LambdaStackSummary | None = None,
# ) -> Single[S, A, Scheduler, Exception]:
#     if stack is None:
#         stack = init_empty_lambda_stack()
#
#     def schedule_relative(scheduler: Scheduler) -> SingleNode[S, A, Scheduler, Never]:
#         return init_schedule_relative(
#             duetime=duetime,
#             scheduler=scheduler,
#             stack=stack,
#         )
#
#     if scheduler is None:
#         return init_single(
#             child=init_flat_map(
#                 child=init_get_default_scheduler(stack=stack),
#                 func=schedule_relative,
#                 stack=stack,
#             )
#         )
#
#     else:
#         return init_single(schedule_relative(scheduler))


# def schedule_absolute[S: State, A: SubscribeArgs, E](
#     duetime: datetime,
#     scheduler: Scheduler | None = None,
#     stack: LambdaStackSummary | None = None,
# ) -> Single[S, A, Scheduler, Exception]:
#     if stack is None:
#         stack = init_empty_lambda_stack()
#
#     def schedule_absolute(scheduler: Scheduler) -> SingleNode[S, A, Scheduler, Never]:
#         return init_schedule_absolute(
#             duetime=duetime,
#             scheduler=scheduler,
#             stack=stack,
#         )
#
#     if scheduler is None:
#         return init_single(
#             child=init_flat_map(
#                 child=init_get_default_scheduler(stack=stack),
#                 func=schedule_absolute,
#                 stack=stack,
#             )
#         )
#
#     else:
#         return init_single(schedule_absolute(scheduler))


# class zip[S: State, A: SubscribeArgs, U, E]:
#     def __new__(
#             cls,
#             children: tuple[RxSingleNode[S, A, U, E], ...],
#             # stacks: tuple[StackSummary, ...] | None = None,
#     ) -> RxSingle[S, A, list[U], E | Exception]:
#         # if stacks is None:
#         #     stacks = tuple()
#
#         return init_rx_single(
#             child=Zip(
#                 children=children,
#                 # stack=stack,
#             )
#         )
