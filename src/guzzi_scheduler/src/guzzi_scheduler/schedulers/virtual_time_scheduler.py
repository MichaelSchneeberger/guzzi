from abc import ABC, abstractmethod
from collections import deque
from dataclasses import dataclass
from logging import Logger
import math
from threading import Lock
from typing import override
import datetime
import heapq

from guzzi_contcert import (
    init_async_index_translation,
    init_atomic_contcert,
    init_empty_contcert,
)
from guzzi_contcert.typing import AsyncIndexTranslation, ContCert

from guzzi_scheduler.contcert_provider import ContCertProvider
from guzzi_scheduler.task import Task
from guzzi_scheduler.scheduler import Scheduler

# States
########


@dataclass(frozen=True)
class VirtualSchedulerState: ...


class Initial(VirtualSchedulerState): ...


@dataclass(frozen=True)
class Active(VirtualSchedulerState):
    n_immediate: int
    n_delayed: int
    completed: bool


class Idle(Active):
    """The virtual scheduler is ready to advance."""


class Advancing(Active):
    """
    The virtual scheduler is currently advancing; it cannot be (concurrently) advanced in this state.
    """


class ImmediateTaskReady(Advancing): ...


class DelayedTaskPending(Advancing): ...


class Terminated(VirtualSchedulerState): ...


@dataclass(frozen=True)
class Error(VirtualSchedulerState):
    msg: str


# Transitions
#############


class VirtualSchedulerTransition(ABC):
    @abstractmethod
    def get_state(self) -> VirtualSchedulerState: ...


@dataclass(frozen=True)
class FromStateTransition(VirtualSchedulerTransition):
    state: VirtualSchedulerState

    @override
    def get_state(self):
        return self.state


@dataclass
class StartTransition(VirtualSchedulerTransition):
    child: VirtualSchedulerTransition

    @override
    def get_state(self):
        match p_state := self.child.get_state():
            case Initial():
                return Active(
                    n_immediate=0,
                    n_delayed=0,
                    completed=False,
                )

            case _:
                return Error(f"StartTransition: Unexpected State {p_state}.")


@dataclass
class AdvanceTransition(VirtualSchedulerTransition):
    child: VirtualSchedulerTransition

    @override
    def get_state(self):
        match p_state := self.child.get_state():
            case Advancing():
                return Error(
                    "AdvanceTransition: Virtual scheduler is already advancing."
                )

            case Active(
                n_immediate=n_immediate,
                n_delayed=n_delayed,
                completed=completed,
            ):
                return Advancing(
                    n_immediate=n_immediate,
                    n_delayed=n_delayed,
                    completed=completed,
                )

            case Error():
                return p_state

            case _:
                return Error(f"AdvanceTransition: Unexpected State {p_state}.")


@dataclass
class IterateLoopTransition(VirtualSchedulerTransition):
    child: VirtualSchedulerTransition

    @override
    def get_state(self):
        match p_state := self.child.get_state():
            case Advancing(
                n_immediate=n_immediate,
                n_delayed=n_delayed,
                completed=completed,
            ):
                # An immediate task is pending
                if n_immediate > 0:
                    state = ImmediateTaskReady(
                        n_immediate=n_immediate - 1,
                        n_delayed=n_delayed,
                        completed=completed,
                    )

                # A delayed task must be checked if it is due.
                elif n_delayed > 0:
                    state = DelayedTaskPending(
                        n_immediate=n_immediate,
                        n_delayed=n_delayed,
                        completed=completed,
                    )

                elif completed:
                    state = Terminated()

                else:
                    state = Idle(
                        n_immediate=n_immediate,
                        n_delayed=n_delayed,
                        completed=completed,
                    )

                return state

            case Error() | Terminated():
                return p_state

            case _:
                return Error(f"IterateLoopTransition: Unexpected State {p_state}.")


@dataclass
class DelayedTaskReadyTransition(VirtualSchedulerTransition):
    child: VirtualSchedulerTransition

    @override
    def get_state(self):
        match p_state := self.child.get_state():
            case Advancing(
                n_immediate=n_immediate,
                n_delayed=n_delayed,
                completed=completed,
            ):
                return Active(
                    n_immediate=n_immediate + 1,
                    n_delayed=n_delayed - 1,
                    completed=completed,
                )

            case Error():
                return p_state

            case _:
                return Error(f"DelayedTaskReadyTransition: Unexpected State {p_state}.")


@dataclass
class ScheduleImmediateTransition(VirtualSchedulerTransition):
    child: VirtualSchedulerTransition

    @override
    def get_state(self):
        match p_state := self.child.get_state():
            case Active(
                n_immediate=n_immediate,
                n_delayed=n_delayed,
                completed=completed,
            ):
                return Active(
                    n_immediate=n_immediate + 1,
                    n_delayed=n_delayed,
                    completed=completed,
                )

            case Error():
                return p_state

            case Initial():
                return Error(
                    "ScheduleImmediateTransition: The scheduler has not been started."
                )

            case Terminated():
                return Error(
                    "ScheduleImmediateTransition: The scheduler has been terminated."
                )

            case _:
                return Error(
                    f"ScheduleImmediateTransition: Unexpected State {p_state}."
                )


@dataclass
class ScheduleDelayedTransition(VirtualSchedulerTransition):
    child: VirtualSchedulerTransition

    @override
    def get_state(self):
        match p_state := self.child.get_state():
            case Active(
                n_immediate=n_immediate,
                n_delayed=n_delayed,
                completed=completed,
            ):
                return Active(
                    n_immediate=n_immediate,
                    n_delayed=n_delayed + 1,
                    completed=completed,
                )

            case Error():
                return p_state

            case Initial():
                return Error(
                    "ScheduleDelayedTransition: The scheduler has not been started."
                )

            case Terminated():
                return Error(
                    "ScheduleDelayedTransition: The scheduler has been terminated."
                )

            case _:
                return Error(f"ScheduleDelayedTransition: Unexpected State {p_state}.")


@dataclass
class CompleteRequestTransition(VirtualSchedulerTransition):
    child: VirtualSchedulerTransition

    @override
    def get_state(self):
        match p_state := self.child.get_state():
            case Advancing():
                return Error(
                    "CompleteRequestTransition: Virtual scheduler is already advancing."
                )

            case Active(
                n_immediate=n_immediate,
                n_delayed=n_delayed,
                completed=completed,
            ):
                if completed:
                    return Error(
                        "CompleteRequestTransition: The scheduler has already been completed"
                    )

                if n_immediate > 0 or n_delayed > 0:
                    return Advancing(
                        n_immediate=n_immediate,
                        n_delayed=n_delayed,
                        completed=True,
                    )
                else:
                    return Terminated()

            case Error():
                return p_state

            case Initial():
                return Error(
                    "CompleteRequestTransition: The scheduler has not been started."
                )

            case Terminated():
                return Error(
                    "CompleteRequestTransition: The scheduler has already been terminated."
                )

            case _:
                return Error(f"CompleteRequestTransition: Unexpected State {p_state}.")


@dataclass(order=True)
class VirtualScheduledTask(Task):
    duetime: float


@dataclass
class VirtualTimeSchedulerBase(Scheduler):
    start_datetime: datetime.datetime
    # The current time of the virtual scheduler
    time: float
    lambda_trace_logger: Logger
    transition_lock: Lock
    transition: VirtualSchedulerTransition
    immediate_tasks: deque[Task]
    delayed_tasks_lock: Lock
    delayed_tasks: list[VirtualScheduledTask]
    async_index_translation: AsyncIndexTranslation

    # def start(self, cert: ContCert):
    #     async_index_translation = init_async_index_translation(
    #         cert=cert,
    #         lambda_trace_logger=self.lambda_trace_logger,
    #     )
    #
    #     transition = StartTransition(
    #         child=None,  # pyright: ignore[reportArgumentType]
    #     )
    #
    #     with self.transition_lock:
    #         transition.child = self.transition
    #         state = transition.get_state()
    #
    #         self.transition = FromStateTransition(
    #             state=state,
    #         )
    #
    #         match state:
    #             case Active():
    #                 self.async_index_translation = async_index_translation
    #
    #             case _:
    #                 pass
    #
    #     match state:
    #         case Error(msg):
    #             raise Exception(msg)
    #
    #         case _:
    #             pass

    def _loop(self, time: float):
        # immediate_tasks = self.immediate_tasks
        # delayed_tasks = self.delayed_tasks
        #
        # transition = AdvanceTransition(
        #     child=None,  # pyright: ignore[reportArgumentType]
        # )
        #
        # with self.transition_lock:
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

        while True:
            transition = IterateLoopTransition(
                child=None,  # pyright: ignore[reportArgumentType]
            )

            with self.transition_lock:
                transition.child = self.transition
                state = transition.get_state()

                self.transition = FromStateTransition(
                    state=state,
                )

            match state:
                case ImmediateTaskReady():
                    next_task = self.immediate_tasks.popleft()

                    # if task it cancelled, retrieve certificate from is_cancelled
                    if next_task.cancellation and (
                        cert := next_task.cancellation.is_cancelled()
                    ):
                        pass

                    else:
                        # call scheduled task
                        cert = next_task.callable()

                        if not isinstance(cert, ContCert):  # pyright: ignore[reportUnnecessaryIsInstance]
                            raise AssertionError(
                                f"Task {callable} returned non valid certificate {cert}."
                            )

                    self.async_index_translation.decrease(
                        cert=cert,
                        lambda_trace_logger=self.p_lambda_trace_logger,
                    )

                case DelayedTaskPending():
                    next_task = self.delayed_tasks.pop()

                    if next_task.duetime <= time:
                        transition = DelayedTaskReadyTransition(
                            child=None,  # pyright: ignore[reportArgumentType]
                        )

                        with self.transition_lock:
                            transition.child = self.transition
                            self.transition = transition

                        state = transition.get_state()
                        match state:
                            case Error(msg):
                                raise Exception(msg)

                            case Active():
                                self.time = next_task.duetime
                                self.immediate_tasks.append(next_task)

                    else:
                        break

                case Idle() | Terminated():
                    self.time = time
                    break

                case Error(msg):
                    raise Exception(msg)

    def advance_to(self, time: float):
        transition = AdvanceTransition(
            child=None,  # pyright: ignore[reportArgumentType]
        )

        with self.transition_lock:
            transition.child = self.transition
            self.transition = transition

        state = transition.get_state()
        match state:
            case Error(msg):
                raise Exception(msg)

            case _:
                pass

        self._loop(time=time)

    def complete(self) -> ContCert:

        transition = CompleteRequestTransition(
            child=None,  # pyright: ignore[reportArgumentType]
        )

        with self.transition_lock:
            transition.child = self.transition
            self.transition = transition

        match transition.get_state():
            case Error(msg):
                raise Exception(msg)

            case _:
                pass

        self._loop(time=math.inf)

        return init_atomic_contcert(
            virtual_count=self.async_index_translation.virtual_count,
            async_index=self.async_index_translation.async_index,
        )

    @override
    def now(self):
        return self.start_datetime + datetime.timedelta(seconds=self.time)

    @override
    def schedule(
        self,
        task: Task,
    ):
        self.immediate_tasks.append(task)

        transition = ScheduleImmediateTransition(
            child=None,  # pyright: ignore[reportArgumentType]
        )

        with self.transition_lock:
            transition.child = self.transition
            self.transition = transition

        match transition.get_state():
            case Error(msg):
                raise Exception(msg)

            case _:
                pass

        return self.async_index_translation.increase(
            lambda_trace_logger=self.lambda_trace_logger,
            virtual_count=task.virtual_count,
            async_index=task.async_index,
        )

    @override
    def schedule_relative(
        self,
        duetime: float,
        task: Task,
    ):
        entry = VirtualScheduledTask(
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

        with self.transition_lock:
            transition.child = self.transition
            self.transition = transition

        match transition.get_state():
            case Error(msg):
                raise Exception(msg)

            case _:
                pass

        return self.async_index_translation.increase(
            lambda_trace_logger=self.lambda_trace_logger,
            virtual_count=task.virtual_count,
            async_index=task.async_index,
        )

    @override
    def schedule_absolute(
        self,
        duetime: datetime.datetime,
        task: Task,
    ):
        duetime_time = (duetime - self.start_datetime).total_seconds()

        return self.schedule_relative(
            duetime=duetime_time,
            task=task,
        )

    # """ Implement abstract methods from async_indexProvider """
    #
    # @property
    # @override
    # def p_min_async_index_capability(self) -> int:
    #     return self.async_index_translation.async_index + 1

    """ Implement abstract methods from InstantScheduler """

    @property
    @override
    def p_lambda_trace_logger(self) -> Logger:
        return self.lambda_trace_logger


@dataclass
class VirtualTimeScheduler(VirtualTimeSchedulerBase):
    def start(self, cert: ContCert):
        async_index_translation = init_async_index_translation(
            cert=cert,
            lambda_trace_logger=self.lambda_trace_logger,
        )

        transition = StartTransition(
            child=None,  # pyright: ignore[reportArgumentType]
        )

        with self.transition_lock:
            transition.child = self.transition
            state = transition.get_state()

            self.transition = FromStateTransition(
                state=state,
            )

            match state:
                case Active():
                    self.async_index_translation = async_index_translation

                case _:
                    pass

        match state:
            case Error(msg):
                raise Exception(msg)

            case _:
                pass


def init_virtual_time_scheduler(lambda_trace_logger: Logger):
    return VirtualTimeScheduler(
        start_datetime=datetime.datetime.now(),
        time=0,
        lambda_trace_logger=lambda_trace_logger,
        transition_lock=Lock(),
        transition=FromStateTransition(state=Initial()),
        immediate_tasks=deque(),
        delayed_tasks_lock=Lock(),
        delayed_tasks=[],
        async_index_translation=None,  # pyright: ignore[reportArgumentType]
    )


@dataclass
class ContainedVirtualTimeScheduler(ContCertProvider, VirtualTimeSchedulerBase):
    lambda_trace_logger: Logger
    provider_lock: Lock
    provider_cert: ContCert

    def start_and_schedule(self, cert: ContCert, task: Task):
        async_index_translation = init_async_index_translation(
            cert=cert,
            lambda_trace_logger=self.lambda_trace_logger,
        )

        transition = StartTransition(
            child=None,  # pyright: ignore[reportArgumentType]
        )

        with self.transition_lock:
            transition.child = self.transition
            state = transition.get_state()

            self.transition = FromStateTransition(
                state=state,
            )

            match state:
                case Active():
                    self.async_index_translation = async_index_translation

                case _:
                    pass

        match state:
            case Error(msg):
                raise Exception(msg)

            case _:
                pass

        cert = self.schedule(task)

        self.provide_cont_cert(cert)

    """ Implement abstract methods from InstantScheduler """

    @property
    @override
    def p_lambda_trace_logger(self) -> Logger:
        return self.lambda_trace_logger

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


def init_contained_virtual_time_scheduler(
    lambda_trace_logger: Logger, async_index: int
):
    return ContainedVirtualTimeScheduler(
        start_datetime=datetime.datetime.now(),
        time=0,
        lambda_trace_logger=lambda_trace_logger,
        transition_lock=Lock(),
        transition=FromStateTransition(state=Initial()),
        immediate_tasks=deque(),
        delayed_tasks_lock=Lock(),
        delayed_tasks=[],
        async_index_translation=None,  # pyright: ignore[reportArgumentType]
        provider_lock=Lock(),
        provider_cert=init_empty_contcert(async_index=async_index),
    )
