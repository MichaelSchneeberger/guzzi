from datetime import datetime
from typing import Never

from guzzi_scheduler.typing import InstantScheduler, Scheduler, Trampoline

from guzzi_single.single_tree.sources.get_default_scheduler import (
    init_get_default_scheduler,
)
from guzzi_single.single_tree.sources.get_trampoline import init_get_trampoline
from guzzi_single.single_tree.sources.schedule import (
    init_sleep,
    init_schedule_absolute,
    init_schedule_on,
    init_schedule_relative,
)
from guzzi_single.single_tree.state import State
from guzzi_single.single_tree.sources.from_value import init_from_value
from guzzi_single.single_tree.subscribe_args import SubscribeArgs
from guzzi_single.single.single import Single, init_single


class from_value[S: State = State, A: SubscribeArgs = SubscribeArgs]:
    def __new__[U](
        cls,
        value: U,
    ) -> Single[S, A, U, Never]:
        return init_single(
            child=init_from_value(
                value=value,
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
    return init_single(
        child=init_sleep(
            duetime=duetime,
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
        ),
    )


def schedule_absolute[S: State, A: SubscribeArgs, E](
    duetime: datetime,
    scheduler: Scheduler,
) -> Single[S, A, Scheduler, Exception]:
    return init_single(
        child=init_schedule_absolute(
            scheduler=scheduler,
            duetime=duetime,
        ),
    )


# class zip[S: State, A: SubscribeArgs, U, E]:
#     def __new__(
#             cls,
#             children: tuple[SingleNode[S, A, U, E], ...],
#             # stacks: tuple[StackSummary, ...] | None = None,
#     ) -> Single[S, A, list[U], E | Exception]:
#         # if stacks is None:
#         #     stacks = tuple()
#
#         return init_rx_single(
#             child=Zip(
#                 children=children,
#                 # stack=stack,
#             )
#         )
