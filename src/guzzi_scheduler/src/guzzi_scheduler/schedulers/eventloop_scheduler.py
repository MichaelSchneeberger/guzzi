from abc import ABC, abstractmethod
from collections import deque
from dataclasses import dataclass
from logging import Logger
from threading import Condition, Lock, Thread
from typing import override
import datetime
import heapq

from guzzi_contcert import init_atomic_contcert, init_empty_contcert
from guzzi_contcert.typing import ContCert

from guzzi_scheduler.contcert_provider import ContCertProvider
from guzzi_scheduler.loop_like_scheduler import LoopLikeScheduler
from guzzi_scheduler.task import DelayedScheduledTask, Task
from guzzi_scheduler.scheduler import Scheduler

# States
########


class EventLoopState: ...


class Initial(EventLoopState): ...


# class Idle(EventLoopState): ...


@dataclass(frozen=True)
class Active(EventLoopState):
    n_immediate: int
    n_delayed: int
    stop_requested: bool


class Idle(Active): ...


idle_state = Idle(
    n_immediate=0,
    n_delayed=0,
    stop_requested=False,
)


class ImmediateTaskReady(Active): ...


class DelayedTaskPending(Active): ...


class Terminated(EventLoopState): ...


@dataclass(frozen=True)
class Error(EventLoopState):
    msg: str


# Transitions
#############


class EventLoopTransition(ABC):
    @abstractmethod
    def get_state(self) -> EventLoopState: ...


@dataclass(frozen=True)
class FromStateTransition(EventLoopTransition):
    state: EventLoopState

    @override
    def get_state(self):
        return self.state


@dataclass
class StartTransition(EventLoopTransition):
    child: EventLoopTransition
    n_immediate: int

    @override
    def get_state(self):
        match p_state := self.child.get_state():
            case Initial():
                return Active(
                    n_immediate=self.n_immediate,
                    n_delayed=0,
                    stop_requested=False,
                )

            case _:
                return Error("EventLoopScheduler has already been started.")


@dataclass
class IterateLoopTransition(EventLoopTransition):
    child: EventLoopTransition

    @override
    def get_state(self):
        match p_state := self.child.get_state():
            case Active(
                n_immediate=n_immediate,
                n_delayed=n_delayed,
                stop_requested=stop_requested,
            ):
                # An immediate task is pending
                if n_immediate > 0:
                    state = ImmediateTaskReady(
                        n_immediate=n_immediate - 1,
                        n_delayed=n_delayed,
                        stop_requested=stop_requested,
                    )

                # A delayed task must be checked if it is due.
                elif n_delayed > 0:
                    state = DelayedTaskPending(
                        n_immediate=n_immediate,
                        n_delayed=n_delayed,
                        stop_requested=stop_requested,
                    )

                elif stop_requested:
                    state = Terminated()

                else:
                    state = idle_state

                return state

            # state set to 'Terminated' by stop transition
            case Terminated():
                return p_state

            case _:
                return Error(f"Unexpected State {p_state}.")


@dataclass
class DelayedTaskReadyTransition(EventLoopTransition):
    child: EventLoopTransition

    @override
    def get_state(self):
        match p_state := self.child.get_state():
            case Active(
                n_immediate=n_immediate,
                n_delayed=n_delayed,
                stop_requested=stop_requested,
            ):
                return Active(
                    n_immediate=n_immediate + 1,
                    n_delayed=n_delayed - 1,
                    stop_requested=stop_requested,
                )

            case _:
                return Error(f"Unexpected State {p_state}.")


@dataclass
class ScheduleImmediateTransition(EventLoopTransition):
    child: EventLoopTransition

    @override
    def get_state(self):
        match p_state := self.child.get_state():
            case Active(
                n_immediate=n_immediate,
                n_delayed=n_delayed,
                stop_requested=stop_requested,
            ):
                return Active(
                    n_immediate=n_immediate + 1,
                    n_delayed=n_delayed,
                    stop_requested=stop_requested,
                )

            case Initial():
                return Error("The scheduler has not been started.")

            case Terminated():
                return Error("The scheduler has been terminated.")

            case _:
                return Error(f"Unexpected State {p_state}.")


@dataclass
class ScheduleDelayedTransition(EventLoopTransition):
    child: EventLoopTransition

    @override
    def get_state(self):
        match p_state := self.child.get_state():
            case Active(
                n_immediate=n_immediate,
                n_delayed=n_delayed,
                stop_requested=stop_requested,
            ):
                if stop_requested:
                    return Error("The scheduler has already been stopped.")

                return Active(
                    n_immediate=n_immediate,
                    n_delayed=n_delayed + 1,
                    stop_requested=stop_requested,
                )

            case Initial():
                return Error("The scheduler has not been started.")

            case Terminated():
                return Error("The scheduler has been terminated.")

            case _:
                return Error(f"Unexpected State {p_state}.")


@dataclass
class StopRequestTransition(EventLoopTransition):
    child: EventLoopTransition

    @override
    def get_state(self):
        match p_state := self.child.get_state():
            case Active(
                n_immediate=n_immediate,
                n_delayed=n_delayed,
            ):
                if n_immediate > 0 or n_delayed > 0:
                    return Active(
                        n_immediate=n_immediate,
                        n_delayed=n_delayed,
                        stop_requested=True,
                    )

                else:
                    return Terminated()

            case Initial():
                return Error("The scheduler has not been started.")

            case Terminated():
                return Error("The scheduler has already been terminated.")

            case _:
                return Error(f"Unexpected State {p_state}.")


@dataclass
class EventLoopSchedulerBase(LoopLikeScheduler, Scheduler):
    lambda_trace_logger: Logger
    condition: Condition
    immediate_tasks: deque[Task]
    delayed_tasks_lock: Lock
    delayed_tasks: list[DelayedScheduledTask]
    transition: EventLoopTransition

    def _loop(self):
        condition = self.condition
        immediate_tasks = self.immediate_tasks
        delayed_tasks = self.delayed_tasks

        # transition = StartTransition(
        #     child=None,  # pyright: ignore[reportArgumentType]
        # )
        #
        # with condition:
        #     transition.child = self.transition
        #     self.transition = transition
        #
        # state = transition.get_state()
        # match state:
        #     case Error(msg):
        #         raise Exception(msg)
        #
        #     case _:
        #         pass
        #
        # if started_callback:
        #     started_callback()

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
                    case Idle():
                        # Wait until a new task is scheduled
                        _ = condition.wait()
                        continue

                    case _:
                        pass

            match state:
                case ImmediateTaskReady():
                    next_task = immediate_tasks.popleft()

                    self._execute_task(
                        task=next_task,
                    )

                case DelayedTaskPending():
                    with self.delayed_tasks_lock:
                        next_task = delayed_tasks.pop(0)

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
                            case Error(msg):
                                raise Exception(msg)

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

                case Terminated():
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
            case Error(msg):
                raise Exception(msg)

            case _:
                pass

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
            case Error(msg):
                raise Exception(msg)

            case _:
                pass

        return init_atomic_contcert(
            virtual_count=task.virtual_count,
            async_index=task.async_index,
        )

    def stop(
        self,
    ) -> None:
        """
        The stop function is capable of creating the finishing Continuation
        """

        transition = StopRequestTransition(
            child=None,  # pyright: ignore[reportArgumentType]
        )

        with self.condition:
            transition.child = self.transition
            self.transition: EventLoopTransition = transition

            self.condition.notify()

        match transition.get_state():
            case Error(msg):
                raise Exception(msg)

            case _:
                pass

        # return self._stop_unsafe(virtual_count=virtual_count, stack=stack)

    # """ Implement abstract methods from async_indexProvider """
    #
    # @property
    # @override
    # def p_min_async_index_capability(self) -> int:
    #     return 0

    """ Implement abstract methods from InstantScheduler """

    @property
    @override
    def p_lambda_trace_logger(self) -> Logger:
        return self.lambda_trace_logger


@dataclass
class EventLoopScheduler(EventLoopSchedulerBase):
    def start(self):
        transition = StartTransition(
            child=None,  # pyright: ignore[reportArgumentType]
            n_immediate=0,
        )

        with self.condition:
            transition.child = self.transition
            self.transition = transition

        state = transition.get_state()
        match state:
            case Error(msg):
                raise Exception(msg)

            case _:
                pass

        self._loop()

    def run(
        self,
        task: Task,
    ) -> ContCert:
        transition = StartTransition(
            child=None,  # pyright: ignore[reportArgumentType]
            n_immediate=0,
        )

        with self.condition:
            transition.child = self.transition
            self.transition = transition

        state = transition.get_state()
        match state:
            case Error(msg):
                raise Exception(msg)

            case _:
                pass

        cert = self.schedule(task)

        self._loop()

        return cert


def init_event_loop_scheduler(lambda_trace_logger: Logger):
    return EventLoopScheduler(
        lambda_trace_logger=lambda_trace_logger,
        condition=Condition(),
        transition=FromStateTransition(state=Initial()),
        immediate_tasks=deque(),
        delayed_tasks_lock=Lock(),
        delayed_tasks=[],
    )


def init_event_loop_scheduler_on_thread(lambda_trace_logger: Logger):
    scheduler = init_event_loop_scheduler(
        lambda_trace_logger=lambda_trace_logger,
    )

    Thread(target=scheduler.start, daemon=True).start()

    return scheduler


@dataclass
class ContainedEventLoopScheduler(ContCertProvider, EventLoopSchedulerBase):
    provider_lock: Lock
    provider_cert: ContCert

    def run(
        self,
        task: Task,
    ) -> ContCert:
        transition = StartTransition(
            child=None,  # pyright: ignore[reportArgumentType]
            n_immediate=0,
        )

        with self.condition:
            transition.child = self.transition
            self.transition = transition

        state = transition.get_state()
        match state:
            case Error(msg):
                raise Exception(msg)

            case _:
                pass

        cert = self.schedule(task)

        self.provide_cont_cert(
            cert=cert,
            # stacks=tuple(),
        )

        self._loop()

        return self.p_provider_cert

    """ Implement abstract methods from guzzi_contcertProvider """

    @property
    @override
    def p_provider_cert(self) -> ContCert:
        return self.provider_cert

    @p_provider_cert.setter
    def p_provider_cert(self, val: ContCert):
        self.provider_cert = val

    @property
    @override
    def p_provider_lock(self) -> Lock:
        return self.provider_lock

    @property
    @override
    def p_lambda_trace_logger(self) -> Logger:
        return self.lambda_trace_logger


def init_contained_event_loop_scheduler(
    lambda_trace_logger: Logger,
    async_index: int,
):
    return ContainedEventLoopScheduler(
        lambda_trace_logger=lambda_trace_logger,
        provider_lock=Lock(),
        provider_cert=init_empty_contcert(async_index=async_index),
        condition=Condition(),
        transition=FromStateTransition(state=Initial()),
        immediate_tasks=deque(),
        delayed_tasks_lock=Lock(),
        delayed_tasks=[],
    )
