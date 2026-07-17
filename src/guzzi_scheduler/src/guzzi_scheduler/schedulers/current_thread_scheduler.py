from abc import ABC, abstractmethod
from collections import deque
from dataclasses import dataclass
from logging import Logger
from threading import Condition, Lock
from typing import override
import datetime
import heapq

from guzzi_contcert import init_atomic_contcert

from guzzi_scheduler.loop_like_scheduler import LoopLikeScheduler
from guzzi_scheduler.task import DelayedScheduledTask, Task
from guzzi_scheduler.scheduler import Scheduler


# States
########


class CurrentThreadState: ...


@dataclass(frozen=True)
class Active(CurrentThreadState):
    n_immediate: int
    n_delayed: int


class Idle(Active): ...


idle_state = Idle(
    n_immediate=0,
    n_delayed=0,
)


class ImmediateTaskReady(Active): ...


class DelayedTaskPending(Active): ...


@dataclass(frozen=True)
class Error(CurrentThreadState):
    msg: str


# Transitions
#############


class CurrentThreadTransition(ABC):
    @abstractmethod
    def get_state(self) -> CurrentThreadState: ...


@dataclass(frozen=True)
class FromStateTransition(CurrentThreadTransition):
    state: CurrentThreadState

    @override
    def get_state(self):
        return self.state


@dataclass
class IterateLoopTransition(CurrentThreadTransition):
    child: CurrentThreadTransition

    @override
    def get_state(self):
        match p_state := self.child.get_state():
            case Active(
                n_immediate=n_immediate,
                n_delayed=n_delayed,
            ):
                # An immediate task is pending
                if n_immediate > 0:
                    state = ImmediateTaskReady(
                        n_immediate=n_immediate - 1,
                        n_delayed=n_delayed,
                    )

                # A delayed task must be checked if it is due.
                elif n_delayed > 0:
                    state = DelayedTaskPending(
                        n_immediate=n_immediate,
                        n_delayed=n_delayed,
                    )

                else:
                    state = idle_state

                return state

            case _:
                return Error(f"Unexpected State {p_state}.")


@dataclass
class DelayedTaskReadyTransition(CurrentThreadTransition):
    child: CurrentThreadTransition

    @override
    def get_state(self):
        match p_state := self.child.get_state():
            case Active(
                n_immediate=n_immediate,
                n_delayed=n_delayed,
            ):
                return Active(
                    n_immediate=n_immediate + 1,
                    n_delayed=n_delayed - 1,
                )

            case _:
                return Error(f"Unexpected State {p_state}.")


@dataclass
class ScheduleImmediateTransition(CurrentThreadTransition):
    child: CurrentThreadTransition

    @override
    def get_state(self):
        match p_state := self.child.get_state():
            case Active(
                n_immediate=n_immediate,
                n_delayed=n_delayed,
            ):
                return Active(
                    n_immediate=n_immediate + 1,
                    n_delayed=n_delayed,
                )
            case _:
                return Error(f"Unexpected State {p_state}.")


@dataclass
class ScheduleDelayedTransition(CurrentThreadTransition):
    child: CurrentThreadTransition

    @override
    def get_state(self):
        match p_state := self.child.get_state():
            case Active(
                n_immediate=n_immediate,
                n_delayed=n_delayed,
            ):
                return Active(
                    n_immediate=n_immediate,
                    n_delayed=n_delayed + 1,
                )

            case _:
                return Error(f"Unexpected State {p_state}.")


@dataclass
class CurrentThreadScheduler(LoopLikeScheduler, Scheduler):
    lambda_trace_logger: Logger
    condition: Condition
    immediate_tasks: deque[Task]
    delayed_tasks_lock: Lock
    delayed_tasks: list[DelayedScheduledTask]
    transition: CurrentThreadTransition

    def _start_loop(self):
        condition = self.condition
        immediate_tasks = self.immediate_tasks
        delayed_tasks = self.delayed_tasks

        while True:
            transition = IterateLoopTransition(
                child=None,  # pyright: ignore[reportArgumentType]
            )

            with condition:
                transition.child = self.transition
                state = transition.get_state()

                self.transition = FromStateTransition(
                    state=state,
                )

            match state:
                case ImmediateTaskReady():
                    next_task = immediate_tasks.popleft()

                    self._execute_task(
                        task=next_task,
                    )

                case DelayedTaskPending():
                    next_task = delayed_tasks.pop()

                    if (
                        datetime.timedelta(0)
                        <= datetime.datetime.now() - next_task.duetime
                    ):
                        transition = DelayedTaskReadyTransition(
                            child=None,  # pyright: ignore[reportArgumentType]
                        )

                        with condition:
                            transition.child = self.transition
                            self.transition = transition

                        state = transition.get_state()
                        match state:
                            case Error():
                                raise Exception(
                                    "EventLoopScheduler has already been started."
                                )

                            case Active():
                                immediate_tasks.append(next_task)

                    else:
                        with self.delayed_tasks_lock:
                            heapq.heappush(delayed_tasks, next_task)

                        timedelta = (
                            next_task.duetime - datetime.datetime.now()
                        ).total_seconds()
                        if 0 < timedelta:
                            with condition:
                                _ = condition.wait(timedelta)

                # No more tasks are scheduled
                case Idle():
                    break

                case Error(msg):
                    raise Exception(msg)

    @override
    def now(self):
        return datetime.datetime.now()

    @override
    def schedule(
        self,
        task: Task,
    ):
        self.immediate_tasks.append(task)

        transition = ScheduleImmediateTransition(
            child=None,  # pyright: ignore[reportArgumentType]
        )

        condition = self.condition
        with condition:
            transition.child = self.transition
            self.transition = transition

            condition.notify()

        match transition.get_state():
            case Active(n_immediate=n_immediate):
                if n_immediate == 1:
                    self._start_loop()

            case Error(msg):
                raise Exception(msg)

        return init_atomic_contcert(
            virtual_count=task.virtual_count,
            async_index=task.async_index,
        )

    @override
    def schedule_relative(
        self,
        duetime: float,
        task: Task,
    ):
        duetime_datetime = datetime.datetime.now() + datetime.timedelta(seconds=duetime)

        return self.schedule_absolute(
            duetime=duetime_datetime,
            task=task,
        )

    @override
    def schedule_absolute(
        self,
        duetime: datetime.datetime,
        task: Task,
    ):
        entry = DelayedScheduledTask(
            duetime=duetime,
            callable=task.callable,
            virtual_count=task.virtual_count,
            async_index=task.async_index,
            cancellation=task.cancellation,
        )

        with self.delayed_tasks_lock:
            heapq.heappush(self.delayed_tasks, entry)

        transition = ScheduleDelayedTransition(
            child=None,  # pyright: ignore[reportArgumentType]
        )

        condition = self.condition
        with condition:
            transition.child = self.transition
            self.transition = transition

            condition.notify()

        match transition.get_state():
            case Active(n_immediate=n_immediate):
                if n_immediate == 1:
                    self._start_loop()

            case Error(msg):
                raise Exception(msg)

        return init_atomic_contcert(
            virtual_count=task.virtual_count,
            async_index=task.async_index,
        )

    """ Implement abstract methods from InstantScheduler """

    @property
    @override
    def p_lambda_trace_logger(self) -> Logger:
        return self.lambda_trace_logger


def init_current_thread_scheduler(lambda_trace_logger: Logger):
    return CurrentThreadScheduler(
        lambda_trace_logger=lambda_trace_logger,
        condition=Condition(),
        transition=FromStateTransition(state=idle_state),
        immediate_tasks=deque(),
        delayed_tasks_lock=Lock(),
        delayed_tasks=[],
    )
