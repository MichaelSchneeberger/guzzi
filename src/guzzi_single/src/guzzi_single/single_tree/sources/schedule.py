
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

from guzzi_single.cancellable import init_cancellation_state
from guzzi_single.single_tree.notifications import init_on_success
from guzzi_single.single_tree.observer import Observer
from guzzi_single.single_tree.base_state import BaseState
from guzzi_single.single_tree.node import SingleNode
from guzzi_single.single_tree.base_subscribe_args import BaseSubscribeArgs
from guzzi_single.single_tree.subscription_result import SubscriptionResult, init_subscription_result


type E = Never

@dataclass(frozen=True)
class ScheduleBase[S: BaseState, A: BaseSubscribeArgs, U: InstantScheduler](
    SingleNode[S, A, U, E], ABC
):
    @abstractmethod
    def _get_scheduler(self, default_scheduler: Scheduler) -> U: ...

    @abstractmethod
    def _schedule(self, task: Task, scheduler: U) -> ContCert: ...

    """ Implement abstract methods from SingleNode """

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

    """ Implement abstract methods from SingleLeave """

    @override
    def subscribe(
        self,
        state: S,
        observer: Observer[U, E],
        args: BaseSubscribeArgs,
    ) -> tuple[S, SubscriptionResult]:
        cancellation = init_cancellation_state()

        def item_task_callable():
            scheduler = self._get_scheduler(state.p_default_scheduler)

            def schedule_task_callable():
                def inner_item_task_callable():
                    trampoline = gs.init_trampoline(
                        error_logger=state.p_error_logger,
                    )

                    def trampoline_task_callable():
                        return observer.notify(
                            init_on_success(
                                item=scheduler,
                                trampoline=trampoline,
                                item_scheduler=item_scheduler,
                            )
                        )

                    return trampoline.run(
                        gs.init_task(
                            callable=trampoline_task_callable,
                            virtual_count=args.p_virtual_count,
                            async_index=args.p_async_index,
                            cancellation=cancellation,
                        ),
                    )

                match scheduler:
                    case LoopLikeScheduler():
                        item_scheduler = scheduler
                        return inner_item_task_callable()

                    case _:
                        item_scheduler = gs.init_trampoline(
                            error_logger=state.p_error_logger,
                        )

                        cert = item_scheduler.schedule(
                            gs.init_task(
                                callable=inner_item_task_callable,
                                virtual_count=args.p_virtual_count,
                                async_index=args.p_async_index,
                                cancellation=cancellation,
                            ),
                        )
                        return cert

            # execute OnNext on dedicated scheduler
            cert = self._schedule(
                task=gs.init_task(
                    callable=schedule_task_callable,
                    virtual_count=args.p_virtual_count,
                    async_index=args.p_async_index,
                    cancellation=cancellation,
                ),
                scheduler=scheduler,
            )
            return cert

        # ensures synchronization of the first item when subscribing
        cert = state.p_item_scheduler.schedule(
            gs.init_task(
                callable=item_task_callable,
                virtual_count=args.p_virtual_count,
                async_index=args.p_async_index,
                cancellation=cancellation,
            ),
        )
        return state, init_subscription_result(
            certificate=cert,
            cancellable=cancellation,
        )




@dataclass(frozen=True)
class ScheduleOn[S: BaseState, A: BaseSubscribeArgs, U: InstantScheduler](
    ScheduleBase[S, A, U]
):
    scheduler: U

    @override
    def __str__(self) -> str:
        return f"schedule_on({self.scheduler})"

    @override
    def _get_scheduler(self, default_scheduler: Scheduler) -> U:
        return self.scheduler

    @override
    def _schedule(self, task: Task, scheduler: U) -> ContCert:
        return scheduler.schedule(task)


class init_schedule_on[S: BaseState, A: BaseSubscribeArgs]:
    def __new__[U: InstantScheduler](
        cls,
        scheduler: U,
    ) -> ScheduleOn[S, A, U]:
        return ScheduleOn(
            scheduler=scheduler,
        )

@dataclass(frozen=True)
class Sleep[S: BaseState, A: BaseSubscribeArgs](
    ScheduleBase[S, A, Scheduler]
):
    duetime: float

    @override
    def __str__(self) -> str:
        return f"sleep({self.duetime})"

    @override
    def _get_scheduler(self, default_scheduler: Scheduler) -> Scheduler:
        return default_scheduler

    @override
    def _schedule(self, task: Task, scheduler: Scheduler) -> ContCert:
        return scheduler.schedule_relative(
            task=task,
            duetime=self.duetime,
        )


class init_sleep[S: BaseState, A: BaseSubscribeArgs]:
    def __new__(
        cls,
        duetime: float,
    ) -> Sleep[S, A]:
        return Sleep(
            duetime=duetime,
        )

@dataclass(frozen=True)
class ScheduleRelative[S: BaseState, A: BaseSubscribeArgs, U: Scheduler](
    ScheduleBase[S, A, U]
):
    duetime: float
    scheduler: U

    @override
    def __str__(self) -> str:
        return f"schedule_relative({self.scheduler}, {self.duetime})"

    @override
    def _get_scheduler(self, default_scheduler: Scheduler) -> U:
        return self.scheduler

    @override
    def _schedule(self, task: Task, scheduler: U) -> ContCert:
        return self.scheduler.schedule_relative(
            task=task,
            duetime=self.duetime,
        )


class init_schedule_relative[S: BaseState, A: BaseSubscribeArgs]:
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
class ScheduleAbsolute[S: BaseState, A: BaseSubscribeArgs, U: Scheduler](
    ScheduleBase[S, A, U]
):
    duetime: datetime
    scheduler: U

    @override
    def __str__(self) -> str:
        return f"schedule_absolute({self.scheduler}, {self.duetime})"

    @override
    def _get_scheduler(self, default_scheduler: Scheduler) -> U:
        return self.scheduler

    @override
    def _schedule(self, task: Task, scheduler: U) -> ContCert:
        return self.scheduler.schedule_absolute(
            task=task,
            duetime=self.duetime,
        )


class init_schedule_absolute[S: BaseState, A: BaseSubscribeArgs]:
    def __new__[U: Scheduler](
        cls,
        scheduler: U,
        duetime: datetime,
    ) -> ScheduleAbsolute[S, A, U]:
        return ScheduleAbsolute(
            scheduler=scheduler,
            duetime=duetime,
        )

