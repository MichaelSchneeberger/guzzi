from __future__ import annotations

from abc import ABC
from collections import deque
from dataclasses import dataclass
from logging import Logger
from threading import Lock
from typing import override

import guzzi_contcert as gc
from guzzi_contcert.contcert import ContCert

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
    lambda_trace_logger: Logger
    deque: deque[Task]
    state_lock: Lock
    state: TrampolineState

    def _loop(
        self,
    ) -> None:
        while True:
            with self.state_lock:
                match self.state:
                    case Active(n_deque=n_deque):
                        if n_deque == 0:
                            self.state = Terminated()
                            break
                        else:
                            self.state = Active(n_deque=n_deque - 1)

            next_task = self.deque.popleft()
            self._execute_task(next_task)

    @override
    def schedule(
        self,
        task: Task,
    ) -> ContCert:

        with self.state_lock:
            match self.state:
                case Active(n_deque=n_deque):
                    self.state = Active(n_deque=n_deque + 1)

                case Initial():
                    raise Exception("The scheduler has not been started.")

                case Terminated():
                    raise Exception("The scheduler has already been terminated.")

                case _:
                    raise Exception(f"Unexpected State {self.state}.")

        self.deque.append(task)
        return gc.init_atomic_contcert(
            virtual_count=task.virtual_count,
            async_index=task.async_index,
        )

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


@dataclass()
class Trampoline(TrampolineSchedulerBase):
    def run(
        self,
        task: Task,
    ) -> ContCert:
        with self.state_lock:
            match self.state:
                case Initial():
                    self.state: TrampolineState = Active(n_deque=0)

                case _:
                    raise Exception("Trampoline has already been started.")

        # The returned certificate is discarded as it is replaced
        # by the certificate generated from stop() method.
        cert = self.schedule(
            task=task,
        )

        self._loop()

        return cert


def init_trampoline(lambda_trace_logger: Logger):
    return Trampoline(
        lambda_trace_logger=lambda_trace_logger,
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
    ) -> ContCert:
        with self.state_lock:
            match self.state:
                case Initial():
                    self.state: TrampolineState = Active(n_deque=0)

                case _:
                    raise Exception("Trampoline has already been started.")

        cert = self.schedule(
            task=task,
        )

        self.provide_cont_cert(
            cert=cert,
        )

        self._loop()

        return self.p_provider_cert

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


def init_contained_trampoline(
    lambda_trace_logger: Logger,
    async_index: int,
):
    return ContainedTrampoline(
        lambda_trace_logger=lambda_trace_logger,
        provider_lock=Lock(),
        provider_cert=gc.init_empty_contcert(async_index=async_index),
        deque=deque(),
        state_lock=Lock(),
        state=Initial(),
    )
