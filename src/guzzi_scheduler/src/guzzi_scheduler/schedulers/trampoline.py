from __future__ import annotations

from abc import ABC
from collections import deque
from dataclasses import dataclass
from logging import Logger
from threading import Lock
from typing import Callable, override

from guzzi_common.error_trace import capture_error_trace
from guzzi_common.typing import ErrorTrace, StackSummary

import guzzi_contcert as gc
from guzzi_contcert.contcert import ContCert

from guzzi_scheduler.cancellation import Cancellation
from guzzi_scheduler.contcert_provider import ContCertProvider
from guzzi_scheduler.loop_like_scheduler import LoopLikeScheduler
from guzzi_scheduler.task import Task


# States
########


class TrampolineState: ...


class Initial(TrampolineState): ...


@dataclass(frozen=True)
class Active(TrampolineState):
    n_deque: int


class Terminated(TrampolineState): ...


@dataclass
class TrampolineSchedulerBase(LoopLikeScheduler, ABC):
    error_logger: Logger
    return_immediate: bool
    deque: deque[Task]
    state_lock: Lock
    state: TrampolineState

    def _loop(
        self,
    ) -> None | ErrorTrace:
        while True:
            with self.state_lock:
                match self.state:
                    case Active(n_deque=n_deque):
                        if n_deque == 0:
                            self.state = Terminated()
                            break
                        else:
                            self.state = Active(n_deque=n_deque - 1)

                    case _:
                        error = capture_error_trace(f"Unexpected state {self.state}")
                        if self.return_immediate:
                            return error
                        else:
                            self.error_logger.error(error.format())

            next_task = self.deque.popleft()

            match self._execute_task(next_task):
                case None:
                    pass

                case ErrorTrace() as error:
                    if self.return_immediate:
                        return error
                    else:
                        self.error_logger.error(error.format())


    # @override
    # def single_shot(
    #     self,
    #     callable: Callable[[], None],
    #     virtual_count: int,
    #     async_index: int,
    #     stack: StackSummary,
    #     cancellation: Cancellation | None = None,
    # ) -> None:
    #     with self.state_lock:
    #         match self.state:
    #             case Active(n_deque=n_deque):
    #                 self.state = Active(n_deque=n_deque + 1)
    #
    #             case Initial():
    #                 error_msg = "The scheduler has not been started."
    #                 return capture_error_trace(error_msg)
    #
    #             case Terminated():
    #                 error_msg = "The scheduler has already been terminated."
    #                 return capture_error_trace(error_msg)
    #
    #             case _:
    #                 error_msg = f"Unexpected State {self.state}."
    #                 return capture_error_trace(error_msg)
    #
    #     self.deque.append(task)

    @override
    def schedule(
        self,
        task: Task,
    ) -> ContCert | ErrorTrace:

        with self.state_lock:
            match self.state:
                case Active(n_deque=n_deque):
                    self.state = Active(n_deque=n_deque + 1)

                case Initial():
                    error_msg = "The scheduler has not been started."
                    return capture_error_trace(error_msg)

                case Terminated():
                    error_msg = "The scheduler has already been terminated."
                    return capture_error_trace(error_msg)

                case _:
                    error_msg = f"Unexpected State {self.state}."
                    return capture_error_trace(error_msg)

        self.deque.append(task)
        return gc.init_atomic_contcert(
            virtual_count=task.virtual_count,
            async_index=task.async_index,
        )


@dataclass()
class Trampoline(TrampolineSchedulerBase):
    def run(
        self,
        task: Task,
    ) -> ContCert | ErrorTrace:
        with self.state_lock:
            match self.state:
                case Initial():
                    self.state: TrampolineState = Active(n_deque=0)

                case _:
                    error_msg = "Trampoline has already been started."
                    return capture_error_trace(error_msg)

        # The returned certificate is discarded as it is replaced
        # by the certificate generated from stop() method.
        schedule_result = self.schedule(
            task=task,
        )

        match schedule_result:
            case ContCert() as cert:
                pass

            case ErrorTrace() as err:
                return err

        match self._loop():
            case None:
                pass

            case ErrorTrace() as err:
                return err

        return cert


def init_trampoline(
    error_logger: Logger,
    return_immediate: bool | None = None,
):
    if return_immediate is None:
        return_immediate = False

    return Trampoline(
        error_logger=error_logger,
        return_immediate=return_immediate,
        deque=deque(),
        state_lock=Lock(),
        state=Initial(),
    )


@dataclass()
class ContainedTrampoline(ContCertProvider, TrampolineSchedulerBase):
    provider_lock: Lock
    provider_cert: ContCert

    def run(
        self,
        task: Task,
    ) -> None | ErrorTrace:
        with self.state_lock:
            match self.state:
                case Initial():
                    self.state: TrampolineState = Active(n_deque=0)

                case _:
                    error_msg = "Trampoline has already been started."
                    return capture_error_trace(error_msg)

        schedule_result = self.schedule(
            task=task,
        )

        match schedule_result:
            case ContCert() as cert:
                pass

            case ErrorTrace() as err:
                return err

        self.provide_cont_cert(
            cert=cert,
        )

        match self._loop():
            case None:
                pass

            case ErrorTrace() as err:
                return err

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


def init_contained_trampoline(
    error_logger: Logger,
    async_index: int,
    return_immediate: bool | None = None,
):
    if return_immediate is None:
        return_immediate = False

    return ContainedTrampoline(
        error_logger=error_logger,
        return_immediate=return_immediate,
        provider_lock=Lock(),
        provider_cert=gc.init_empty_contcert(async_index=async_index),
        deque=deque(),
        state_lock=Lock(),
        state=Initial(),
    )
