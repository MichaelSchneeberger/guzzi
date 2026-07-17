
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime
from typing import Never, override

from guzzi_contcert.typing import ContCert
import guzzi_scheduler as gs
from guzzi_scheduler.typing import (
    InstantScheduler,
    LoopLikeScheduler,
    Scheduler,
    Task,
)

from guzzi_single.single_tree.notifications import init_on_success
from guzzi_single.single_tree.observer import Observer
from guzzi_single.single_tree.state import State
from guzzi_single.single_tree.node import SingleNode
from guzzi_single.single_tree.subscribe_args import SubscribeArgs


type E = Never

@dataclass(frozen=True)
class ScheduleBase[S: State, A: SubscribeArgs, U: InstantScheduler](
    SingleNode[S, A, U, E], ABC
):
    scheduler: U

    @abstractmethod
    def _schedule(self, task: Task) -> ContCert: ...

    """ Implement abstract methods from RxSingleNode """

    @override
    def discover(self, state: S) -> S:
        return state

    @override
    def assign_virtual_count(
        self,
        state: S,
        virtual_count: int,
        async_index: int,
    ) -> S:
        return state

    """ Implement abstract methods from RxSingleLeave """

    @override
    def subscribe(
        self,
        state: S,
        observer: Observer[U, E],
        args: SubscribeArgs,
    ) -> tuple[S, ContCert]:
        def item_task_callable():

            def schedule_task_callable():
                def inner_item_task_callable():
                    trampoline = gs.init_trampoline(
                        lambda_trace_logger=state.p_lambda_trace_logger,
                    )

                    def trampoline_task_callable():
                        return observer.notify(
                            init_on_success(
                                item=self.scheduler,
                                trampoline=trampoline,
                                item_scheduler=item_scheduler,
                            )
                        )

                    return trampoline.run(
                        gs.init_task(
                            callable=trampoline_task_callable,
                            virtual_count=args.virtual_count,
                            async_index=args.async_index,
                            cancellation=args.cancellation,
                        ),
                    )

                match self.scheduler:
                    case LoopLikeScheduler():
                        item_scheduler = self.scheduler
                        return inner_item_task_callable()

                    case _:
                        item_scheduler = gs.init_trampoline(
                            lambda_trace_logger=state.p_lambda_trace_logger,
                        )

                        cert = item_scheduler.schedule(
                            gs.init_task(
                                callable=inner_item_task_callable,
                                virtual_count=args.virtual_count,
                                async_index=args.async_index,
                                cancellation=args.cancellation,
                            ),
                        )
                        return cert

            # execute OnNext on dedicated scheduler
            cert = self._schedule(
                gs.init_task(
                    callable=schedule_task_callable,
                    virtual_count=args.virtual_count,
                    async_index=args.async_index,
                    cancellation=args.cancellation,
                ),
            )
            return cert

        # ensures synchronization of the first item when subscribing
        cert = state.p_item_scheduler.schedule(
            gs.init_task(
                callable=item_task_callable,
                virtual_count=args.virtual_count,
                async_index=args.async_index,
                cancellation=args.cancellation,
            ),
        )
        return state, cert


@dataclass(frozen=True)
class ScheduleOn[S: State, A: SubscribeArgs, U: InstantScheduler](
    ScheduleBase[S, A, U]
):
    @override
    def __str__(self) -> str:
        return f"schedule_on({self.scheduler})"

    @override
    def _schedule(self, task: Task) -> ContCert:
        return self.scheduler.schedule(task)


class init_schedule_on[S: State, A: SubscribeArgs]:
    def __new__[U: InstantScheduler](
        cls,
        scheduler: U,
    ) -> ScheduleOn[S, A, U]:
        return ScheduleOn(
            scheduler=scheduler,
        )


@dataclass(frozen=True)
class ScheduleRelative[S: State, A: SubscribeArgs, U: Scheduler](
    ScheduleBase[S, A, U]
):
    duetime: float

    @override
    def __str__(self) -> str:
        return f"schedule_relative({self.scheduler}, {self.duetime})"

    @override
    def _schedule(self, task: Task) -> ContCert:
        return self.scheduler.schedule_relative(
            task=task,
            duetime=self.duetime,
        )


class init_schedule_relative[S: State, A: SubscribeArgs]:
    def __new__[U: Scheduler](
        cls,
        scheduler: U,
        duetime: float,
    ) -> ScheduleRelative[S, A, U]:
        return ScheduleRelative(
            scheduler=scheduler,
            duetime=duetime,
        )


@dataclass(frozen=True)
class ScheduleAbsolute[S: State, A: SubscribeArgs, U: Scheduler](
    ScheduleBase[S, A, U]
):
    duetime: datetime

    @override
    def __str__(self) -> str:
        return f"schedule_absolute({self.scheduler}, {self.duetime})"

    @override
    def _schedule(self, task: Task) -> ContCert:
        return self.scheduler.schedule_absolute(
            task=task,
            duetime=self.duetime,
        )


class init_schedule_absolute[S: State, A: SubscribeArgs]:
    def __new__[U: Scheduler](
        cls,
        scheduler: U,
        duetime: datetime,
    ) -> ScheduleAbsolute[S, A, U]:
        return ScheduleAbsolute(
            scheduler=scheduler,
            duetime=duetime,
        )

