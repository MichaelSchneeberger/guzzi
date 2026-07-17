from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from logging import Logger
from threading import Lock
from typing import override

from guzzi_contcert.utils import StackSummary, capture_stack_summary, format_paired_traceback
from guzzi_contcert.atomic_contcert import init_atomic_contcert
from guzzi_contcert.contcert import ContCert

# States
########

class AsyncIndexTranslationState: ...

@dataclass(frozen=True)
class Active(AsyncIndexTranslationState):
    async_index_count: dict[int, int]

class Consumed(AsyncIndexTranslationState): ...

@dataclass(frozen=True)
class Error(AsyncIndexTranslationState):
    msg: str

# Transitions
#############

class AsyncIndexTranslationTransition(ABC):
    @abstractmethod
    def get_state(self) -> AsyncIndexTranslationState: ...


@dataclass(frozen=True)
class FromStateTransition(AsyncIndexTranslationTransition):
    state: AsyncIndexTranslationState

    @override
    def get_state(self) -> AsyncIndexTranslationState:
        return self.state


@dataclass(frozen=False)
class IncreaseTransition(AsyncIndexTranslationTransition):
    child: AsyncIndexTranslationTransition
    async_index: int
    virtual_count: int

    @override
    def get_state(self) -> AsyncIndexTranslationState:
        match p_state := self.child.get_state():
            case Active(
                async_index_count=async_index_count,
            ):
                n_async_index_count = dict(async_index_count)

                if self.async_index in n_async_index_count:
                    n_async_index_count[self.async_index] += self.virtual_count
                else:
                    n_async_index_count[self.async_index] = self.virtual_count

                return Active(
                    async_index_count=n_async_index_count,
                )

            case Consumed():
                return Error("async_index Translation has already been consumed.")

            case _:
                return Error(f"Unexpected state {p_state}.")

@dataclass(frozen=False)
class DecreaseTransition(AsyncIndexTranslationTransition):
    child: AsyncIndexTranslationTransition
    virtual_count: int
    async_index: int

    @override
    def get_state(self) -> AsyncIndexTranslationState:
        match p_state := self.child.get_state():
            case Active(
                async_index_count=async_index_count,
            ):
                if self.async_index not in async_index_count:
                    return Error(f"async_index {self.async_index} not contained in {async_index_count}")

                virtual_count = async_index_count[self.async_index]
                if virtual_count < self.virtual_count:
                    return Error(f"{self.virtual_count} exceeds {virtual_count}")

                n_async_index_count = dict(async_index_count)
                if virtual_count == self.virtual_count:
                    del n_async_index_count[self.async_index]
                else:
                    n_async_index_count[self.async_index] -= self.virtual_count

                return Active(
                    async_index_count=n_async_index_count,
                )

            case _:
                return Error(f"Unexpected state {p_state}.")


@dataclass(frozen=False)
class ConsumeTransition(AsyncIndexTranslationTransition):
    child: AsyncIndexTranslationTransition

    @override
    def get_state(self) -> AsyncIndexTranslationState:
        match p_state := self.child.get_state():
            case Active(
                async_index_count=async_index_count,
            ):
                if async_index_count:
                    return Error(f"{async_index_count} is not empty.")

                return Consumed()

            case _:
                return Error(f"Unexpected state {p_state}.")


@dataclass(repr=False)
class AsyncIndexTranslation:
    stack: StackSummary = field(repr=False)
    virtual_count: int
    async_index: int
    async_index_count: dict[int, int]
    lock: Lock
    consumed: bool
    transition: AsyncIndexTranslationTransition

    def increase(
        self, 
        virtual_count: int, 
        async_index: int, 
        lambda_trace_logger: Logger,
    ) -> ContCert:
        if async_index <= self.async_index:
            error_msg = f"The requested async_index {async_index} must be greater than {self.async_index}."
            tb = format_paired_traceback(
                msg=error_msg,
                stack=self.stack,
            )
            lambda_trace_logger.error(tb)
            raise Exception(error_msg)

        transition = IncreaseTransition(
            child=None,  # pyright: ignore[reportArgumentType]
            async_index=async_index,
            virtual_count=virtual_count,
        )

        with self.lock:
            transition.child = self.transition
            self.transition: AsyncIndexTranslationTransition = transition

        match transition.get_state():
            case Error(msg=error_msg):
                tb = format_paired_traceback(
                    msg=error_msg,
                    stack=self.stack,
                )
                lambda_trace_logger.error(tb)
                raise Exception(error_msg)

            case _:
                pass

        return init_atomic_contcert(
            virtual_count=virtual_count,
            async_index=async_index,
        )

    def decrease(
        self,
        cert: ContCert, 
        lambda_trace_logger: Logger,
    ) -> None:
        transition = DecreaseTransition(
            child=None,  # pyright: ignore[reportArgumentType]
            async_index=cert.p_async_index,
            virtual_count=cert.p_virtual_count,
        )

        with self.lock:
            transition.child = self.transition
            self.transition: AsyncIndexTranslationTransition = transition

        match transition.get_state():
            case Error(msg=error_msg):
                tb = format_paired_traceback(
                    msg=error_msg,
                    stack=self.stack,
                )
                lambda_trace_logger.error(tb)
                raise Exception(error_msg)

            case _:
                pass

        cert.consume(
            virtual_count=cert.p_virtual_count,
            async_index=cert.p_async_index,
            lambda_trace_logger=lambda_trace_logger,
        )

    def consume(
        self,
        lambda_trace_logger: Logger,
    ) -> ContCert:
        transition = ConsumeTransition(
            child=None,  # pyright: ignore[reportArgumentType]
        )

        with self.lock:
            transition.child = self.transition
            self.transition: AsyncIndexTranslationTransition = transition

        match transition.get_state():
            case Error(msg=error_msg):
                tb = format_paired_traceback(
                    msg=error_msg,
                    stack=self.stack,
                )
                lambda_trace_logger.error(tb)
                raise Exception(error_msg)

            case _:
                pass

        return init_atomic_contcert(
            virtual_count=self.virtual_count,
            async_index=self.async_index,
        )


def init_async_index_translation(
    cert: ContCert,
    lambda_trace_logger: Logger,
):
    cert.consume(
        virtual_count=cert.p_virtual_count,
        async_index=cert.p_async_index,
        lambda_trace_logger=lambda_trace_logger,
    )

    return AsyncIndexTranslation(
        stack=capture_stack_summary(),
        virtual_count=cert.p_virtual_count,
        async_index=cert.p_async_index,
        async_index_count={},
        lock=Lock(),
        consumed=False,
        transition=FromStateTransition(state=Active(async_index_count={}))
    )

