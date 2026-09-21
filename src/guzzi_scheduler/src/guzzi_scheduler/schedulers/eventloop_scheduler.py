from abc import ABC, abstractmethod
from collections import deque
from dataclasses import dataclass, field
from logging import Logger
from threading import Condition, Lock, Thread
from typing import override
import datetime
import heapq

from guzzi_common import capture_stack_summary
from guzzi_common.error_trace import capture_error_trace
from guzzi_common.typing import ErrorTrace, StackSummary

from guzzi_contcert import init_atomic_contcert, init_empty_contcert
from guzzi_contcert.typing import ContCert

from guzzi_scheduler.contcert_provider import ContCertProvider
from guzzi_scheduler.error_trace import capture_stopped_error_trace
from guzzi_scheduler.loop_like_scheduler import LoopLikeScheduler
from guzzi_scheduler.task import DelayedScheduledTask, Task
from guzzi_scheduler.scheduler import Scheduler

# States
########


class EventLoopState: ...


class Initial(EventLoopState): ...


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


class ErrorBase(EventLoopState, ABC):
    @property
    @abstractmethod
    def p_msg(self) -> str: ...


@dataclass(frozen=True)
class Error(ErrorBase):
    msg: str

    @property
    @override
    def p_msg(self):
        return self.msg


class StopError(ErrorBase):
    @property
    @override
    def p_msg(self):
        return "The scheduler has been terminated."


@dataclass(frozen=True)
class UnexpectedState(ErrorBase):
    state: EventLoopState

    @property
    @override
    def p_msg(self):
        return f"Unexpected State {self.state}."


# Transitions
#############


def start_transition(p_state: EventLoopState, n_immediate: int) -> EventLoopState:
    match p_state:
        case Initial():
            return Active(
                n_immediate=n_immediate,
                n_delayed=0,
                stop_requested=False,
            )

        case _:
            return StopError()


def iterate_loop_transition(
    p_state: EventLoopState,
) -> ImmediateTaskReady | DelayedTaskPending | Terminated | Idle | UnexpectedState:
    match p_state:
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
            return UnexpectedState(p_state)


def delayed_task_ready_transition(p_state: EventLoopState) -> Active | UnexpectedState:
    match p_state:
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
            return UnexpectedState(p_state)


def schedule_immediate_transition(
    p_state: EventLoopState,
) -> Active | Error | StopError | UnexpectedState:
    match p_state:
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
            return StopError()

        case _:
            return UnexpectedState(p_state)


def schedule_delayed_transition(
    p_state: EventLoopState,
) -> Active | Error | StopError | UnexpectedState:
    match p_state:
        case Active(
            n_immediate=n_immediate,
            n_delayed=n_delayed,
            stop_requested=stop_requested,
        ):
            if stop_requested:
                return StopError()

            return Active(
                n_immediate=n_immediate,
                n_delayed=n_delayed + 1,
                stop_requested=stop_requested,
            )

        case Initial():
            return Error("The scheduler has not been started.")

        case Terminated():
            return StopError()

        case _:
            return UnexpectedState(p_state)


def stop_request_transition(
    p_state: EventLoopState,
) -> Active | Terminated | Error | StopError | UnexpectedState:
    match p_state:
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
            return StopError()

        case _:
            return UnexpectedState(p_state)


@dataclass
class EventLoopSchedulerBase(LoopLikeScheduler, Scheduler):
    error_logger: Logger = field(repr=False)
    return_immediate: bool
    condition: Condition
    immediate_tasks: deque[Task]
    delayed_tasks_lock: Lock
    delayed_tasks: list[DelayedScheduledTask]
    state: EventLoopState
    stack_stop: StackSummary | None

    def _loop(self):
        condition = self.condition
        immediate_tasks = self.immediate_tasks
        delayed_tasks = self.delayed_tasks

        while True:
            with condition:
                state = iterate_loop_transition(self.state)
                self.state = state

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

                    match self._execute_task(
                        task=next_task,
                    ):
                        case None:
                            pass

                        case ErrorTrace() as err:
                            self.error_logger.error(err.format())

                case DelayedTaskPending():
                    with self.delayed_tasks_lock:
                        next_task = delayed_tasks.pop(0)

                    if (
                        datetime.timedelta(0)
                        <= datetime.datetime.now() - next_task.duetime
                    ):
                        with condition:
                            state = delayed_task_ready_transition(self.state)
                            self.state = state

                        match state:
                            case Active():
                                immediate_tasks.append(next_task)

                            case UnexpectedState():
                                error = capture_error_trace(state.p_msg)

                                if self.return_immediate:
                                    return error
                                else:
                                    self.error_logger.error(error.format())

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

                case UnexpectedState():
                    error = capture_error_trace(state.p_msg)

                    if self.return_immediate:
                        return error
                    else:
                        self.error_logger.error(error.format())

    @override
    def now(self):
        return datetime.datetime.now()

    @override
    def schedule(
        self,
        task: Task,
    ) -> ContCert | ErrorTrace:
        self.immediate_tasks.append(task)

        condition = self.condition
        with condition:
            state = schedule_immediate_transition(self.state)
            self.state = state

            condition.notify()

        match state:
            case StopError():
                return capture_stopped_error_trace(
                    msg=state.p_msg,
                    stack_stop=self.stack_stop,
                )

            case Error(msg):
                return capture_error_trace(msg)

            case _:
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
    ) -> ContCert | ErrorTrace:
        entry = DelayedScheduledTask(
            duetime=duetime,
            callable=task.callable,
            virtual_count=task.virtual_count,
            async_index=task.async_index,
            cancellation=task.cancellation,
            stack=task.stack,
        )

        with self.delayed_tasks_lock:
            heapq.heappush(self.delayed_tasks, entry)

        condition = self.condition
        with condition:
            state = schedule_delayed_transition(self.state)
            self.state = state

            condition.notify()

        match state:
            case StopError():
                return capture_stopped_error_trace(
                    msg=state.p_msg,
                    stack_stop=self.stack_stop,
                )

            case Error(msg):
                return capture_error_trace(msg)

            case _:
                return init_atomic_contcert(
                    virtual_count=task.virtual_count,
                    async_index=task.async_index,
                )

    def stop(
        self,
    ) -> None | ErrorTrace:
        """
        The stop function is capable of creating the finishing Continuation
        """

        n_stack_stop = capture_stack_summary()

        with self.condition:
            state = stop_request_transition(self.state)
            self.state: EventLoopState = state

            match state:
                case ErrorBase():
                    pass

                case _:
                    self.stack_stop = n_stack_stop

            self.condition.notify()

        match state:
            case StopError():
                return capture_stopped_error_trace(
                    msg=state.p_msg,
                    stack_stop=self.stack_stop,
                )
                # self.error_logger.error(event_trace.format())

            case Error(msg):
                # self.error_logger.error(msg)
                return capture_error_trace(msg=msg)

            case _:
                pass

    # """ Implement abstract methods from InstantScheduler """
    #
    # @property
    # @override
    # def p_error_logger(self) -> Logger:
    #     return self.error_logger


@dataclass
class EventLoopScheduler(EventLoopSchedulerBase):
    def start(self) -> None | ErrorTrace:
        with self.condition:
            state = start_transition(self.state, n_immediate=0)
            self.state: EventLoopState = state

        match state:
            case StopError():
                return capture_stopped_error_trace(
                    msg=state.p_msg,
                    stack_stop=self.stack_stop,
                )
                # self.error_logger.error(event_trace.format())

            case Error(msg):
                # self.error_logger.error(msg)
                return capture_error_trace(msg=msg)

            case _:
                pass

        return self._loop()

    def run(
        self,
        task: Task,
    ) -> ContCert | ErrorTrace:
        with self.condition:
            state = start_transition(self.state, n_immediate=0)
            self.state = state

        match state:
            case Error(msg):
                return capture_error_trace(msg)

            case _:
                pass

        cert = self.schedule(task)

        match self._loop():
            case None:
                pass
            case ErrorTrace() as error:
                return error

        return cert


def init_event_loop_scheduler(
    error_logger: Logger,
    return_immediate: bool | None = None,
):
    if return_immediate is None:
        return_immediate = False

    return EventLoopScheduler(
        error_logger=error_logger,
        return_immediate=return_immediate,
        condition=Condition(),
        state=Initial(),
        immediate_tasks=deque(),
        delayed_tasks_lock=Lock(),
        delayed_tasks=[],
        stack_stop=None,
    )


def init_event_loop_scheduler_on_thread(error_logger: Logger):
    scheduler = init_event_loop_scheduler(
        error_logger=error_logger,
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
    ) -> ContCert | ErrorTrace:
        with self.condition:
            state = start_transition(self.state, n_immediate=0)
            self.state: EventLoopState = state

        match state:
            case Error(msg):
                return capture_error_trace(msg)

            case _:
                pass

        match self.schedule(task):
            case ErrorTrace() as err:
                return capture_error_trace(err.format())

            case ContCert() as cert:
                pass

        self.provide_cont_cert(
            cert=cert,
        )

        match self._loop():
            case None:
                pass
            case ErrorTrace() as error:
                return error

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

    # @property
    # @override
    # def p_error_logger(self) -> Logger:
    #     return self.error_logger


def init_contained_event_loop_scheduler(
    error_logger: Logger,
    async_index: int,
    return_immediate: bool | None = None,
):
    if return_immediate is None:
        return_immediate = False

    return ContainedEventLoopScheduler(
        error_logger=error_logger,
        return_immediate=return_immediate,
        provider_lock=Lock(),
        provider_cert=init_empty_contcert(async_index=async_index),
        condition=Condition(),
        state=Initial(),
        immediate_tasks=deque(),
        delayed_tasks_lock=Lock(),
        delayed_tasks=[],
        stack_stop=None,
    )
