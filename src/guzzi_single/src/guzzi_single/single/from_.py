from datetime import datetime
from typing import Never

from guzzi_reactive_primitives.typing import BaseState, BaseSubscribeArgs

from guzzi_scheduler.typing import InstantScheduler, Scheduler, Trampoline

from guzzi_single.single_tree.fan_in.zip import Zip
from guzzi_single.single_tree.node import SingleNode
from guzzi_single.single_tree.sources.get_default_scheduler import (
    init_get_default_scheduler,
)
from guzzi_single.single_tree.sources.get_lambda_stack import init_get_lambda_trace
from guzzi_single.single_tree.sources.get_trampoline import init_get_trampoline
from guzzi_single.single_tree.sources.schedule import (
    init_sleep,
    init_schedule_absolute,
    init_schedule_on,
    init_schedule_relative,
)

# from guzzi_reactive_primitives.base_state import BaseState
from guzzi_single.single_tree.sources.from_value import init_from_value

# from guzzi_reactive_primitives.base_subscribe_args import BaseSubscribeArgs
from guzzi_single.single.single import (
    Single,
    init_single,
)


class from_value[S: BaseState = BaseState, A: BaseSubscribeArgs = BaseSubscribeArgs]:
    def __new__[U](
        cls,
        value: U,
    ) -> Single[S, A, U, Never]:
        return init_single(
            child=init_from_value[S, A](
                value=value,
            ),
        )


class get_default_scheduler[
    S: BaseState = BaseState,
    A: BaseSubscribeArgs = BaseSubscribeArgs,
]:
    def __new__(
        cls,
    ) -> Single[S, A, Scheduler, Never]:
        return init_single(
            child=init_get_default_scheduler(),
        )


class get_trampoline[
    S: BaseState = BaseState,
    A: BaseSubscribeArgs = BaseSubscribeArgs,
]:
    def __new__(
        cls,
    ) -> Single[S, A, Trampoline, Never]:
        return init_single(
            child=init_get_trampoline(),
        )

class get_lambda_trace[
    S: BaseState,
    A: BaseSubscribeArgs,
    # S: BaseState = BaseState,
    # A: BaseSubscribeArgs = BaseSubscribeArgs,
]:
    def __new__(
        cls,
    ):
        return init_single(
            child=init_get_lambda_trace[S, A](),
        )


def schedule_on[S: BaseState, A: BaseSubscribeArgs](
    scheduler: InstantScheduler,
) -> Single[S, A, InstantScheduler, Exception]:
    return init_single(
        init_schedule_on(
            scheduler=scheduler,
        )
    )


def sleep[S: BaseState, A: BaseSubscribeArgs, E](
    duetime: float,
) -> Single[S, A, Scheduler, Exception]:
    return init_single(
        child=init_sleep(
            duetime=duetime,
        )
    )


def schedule_relative[S: BaseState, A: BaseSubscribeArgs](
    duetime: float,
    scheduler: Scheduler,
) -> Single[S, A, Scheduler, Never]:
    return init_single(
        child=init_schedule_relative(
            duetime=duetime,
            scheduler=scheduler,
        ),
    )


def schedule_absolute[S: BaseState, A: BaseSubscribeArgs, E](
    duetime: datetime,
    scheduler: Scheduler,
) -> Single[S, A, Scheduler, Exception]:
    return init_single(
        child=init_schedule_absolute(
            scheduler=scheduler,
            duetime=duetime,
        ),
    )


class zip[S: BaseState = BaseState, A: BaseSubscribeArgs = BaseSubscribeArgs]:
    def __new__[U, E](
        cls,
        children: tuple[SingleNode[S, A, U, E], ...],
    ) -> Single[S, A, list[U], E | Exception]:
        return init_single(
            child=Zip(
                children=children,
            )
        )
