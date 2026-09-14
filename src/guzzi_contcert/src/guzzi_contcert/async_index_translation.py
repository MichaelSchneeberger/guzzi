from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from threading import Lock

from guzzi_common import capture_stack_summary
from guzzi_common.error_trace import capture_error_trace
from guzzi_common.typing import ErrorTrace, StackSummary

from guzzi_contcert.error_trace import (
    capture_contcert_error_trace,
)
from guzzi_contcert.atomic_contcert import init_atomic_contcert
from guzzi_contcert.contcert import ContCert
from guzzi_contcert.from_ import merge

# States
########


class AsyncIndexTranslationState: ...

@dataclass(frozen=True)
class Initial(AsyncIndexTranslationState):
    pass


@dataclass(frozen=True)
class Active(AsyncIndexTranslationState):
    async_index_count: dict[int, int]


@dataclass(frozen=True)
class Consumed(AsyncIndexTranslationState):
    async_index_count: dict[int, int]


@dataclass(frozen=True)
class Error(AsyncIndexTranslationState):
    msg: str


# Transitions
#############


def activate_transition(
    p_state: AsyncIndexTranslationState,
):
    match p_state:
        case Initial():
            return Active(async_index_count={})

        case _:
            return Error(f"Unexpected state {p_state}.")


def increase_transition(
    p_state: AsyncIndexTranslationState,
    async_index: int,
    virtual_count: int,
):
    match p_state:
        case Active(
            async_index_count=async_index_count,
        ):
            n_async_index_count = dict(async_index_count)

            if async_index in n_async_index_count:
                n_async_index_count[async_index] += virtual_count
            else:
                n_async_index_count[async_index] = virtual_count

            return Active(
                async_index_count=n_async_index_count,
            )

        case Consumed(
            async_index_count=async_index_count,
        ):
            # return Error("async_index Translation has already been consumed.")
            if async_index not in async_index_count:
                return Error("Cannot increase consumed AsyncIndexTranslation")

            elif async_index_count[async_index] + virtual_count <= 0:
                n_async_index_count = dict(async_index_count)
                n_async_index_count[async_index] += virtual_count

            else:
                return Error("Cannot increase consumed AsyncIndexTranslation")

            return Active(
                async_index_count=n_async_index_count,
            )

        case _:
            return Error(f"Unexpected state {p_state}.")


def decrease_translation(
    p_state: AsyncIndexTranslationState,
    async_index: int,
    virtual_count: int,
):
    match p_state:
        case Active(
            async_index_count=async_index_count,
        ):

            n_async_index_count = dict(async_index_count)

            if async_index not in async_index_count:
                n_async_index_count[async_index] = -virtual_count

            elif n_async_index_count[async_index] == virtual_count:
                    del n_async_index_count[async_index]

            else:
                n_async_index_count[async_index] -= virtual_count

            return Active(
                async_index_count=n_async_index_count,
            )

        case _:
            return Error(f"Unexpected state {p_state}.")


def consume_transition(
    p_state: AsyncIndexTranslationState,
):
    match p_state:
        case Active(
            async_index_count=async_index_count,
        ):
            for _, count in async_index_count.items():
                if count <= 0:
                    return Error(f"{count} is positive.")

            return Consumed(async_index_count)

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
    state: AsyncIndexTranslationState

    def activate(self, cert: ContCert) -> None | ErrorTrace:
        result = cert.consume(
            virtual_count=cert.p_virtual_count,
            async_index=cert.p_async_index,
        )

        with self.lock:
            state = increase_transition(
                p_state=self.state,
                virtual_count=cert.p_virtual_count,
                async_index=cert.p_async_index,
            )
            self.state = state

        match result:
            case ErrorTrace():
                return result

            case _:
                pass

        match state:
            case Error(msg=error_msg):
                return capture_error_trace(msg=error_msg)

            case _:
                pass


    def increase(
        self,
        virtual_count: int,
        async_index: int,
    ) -> ContCert | ErrorTrace:
        if async_index >= self.async_index:
            error_msg = f"The requested async_index {async_index} must be greater than {self.async_index}."
            tb = capture_contcert_error_trace(
                msg=error_msg,
                stack_init=self.stack,
            )
            return tb

        with self.lock:
            state = increase_transition(
                p_state=self.state, virtual_count=virtual_count, async_index=async_index
            )
            self.state = state

        match state:
            case Error(msg=error_msg):
                tb = capture_contcert_error_trace(
                    msg=error_msg,
                    stack_init=self.stack,
                )
                return tb

            case _:
                pass

        return init_atomic_contcert(
            virtual_count=virtual_count,
            async_index=async_index,
        )

    def decrease(
        self,
        cert: ContCert | Iterable[ContCert],
    ) -> None | ErrorTrace:

        match cert:
            case ContCert():
                sel_cert = cert

            case _:
                match merge_result := merge(cert):
                    case ContCert():
                        sel_cert = merge_result
                    case ErrorTrace():
                        return merge_result

        with self.lock:
            state = increase_transition(
                p_state=self.state,
                virtual_count=sel_cert.p_virtual_count,
                async_index=sel_cert.p_async_index,
            )
            self.state = state

        match state:
            case Error(msg=error_msg):
                tb = capture_contcert_error_trace(
                    msg=error_msg,
                    stack_init=self.stack,
                )
                return tb

            case _:
                pass

        return sel_cert.consume(
            virtual_count=sel_cert.p_virtual_count,
            async_index=sel_cert.p_async_index,
        )

    def consume(
        self,
        cert: ContCert | Iterable[ContCert] | None = None,
    ) -> ContCert | ErrorTrace:
        if cert is not None:
            match decrease_result := self.decrease(cert=cert):
                case ErrorTrace():
                    return decrease_result
                case _:
                    pass

        with self.lock:
            state = consume_transition(
                p_state=self.state,
            )
            self.state = state

        match state:
            case Error(msg=error_msg):
                tb = capture_contcert_error_trace(
                    msg=error_msg,
                    stack_init=self.stack,
                )
                return tb

            case _:
                pass

        return init_atomic_contcert(
            virtual_count=self.virtual_count,
            async_index=self.async_index,
        )


def init_async_index_translation(
    virtual_count: int,
    async_index: int,
) -> AsyncIndexTranslation:

    return AsyncIndexTranslation(
        stack=capture_stack_summary(),
        virtual_count=virtual_count,
        async_index=async_index,
        async_index_count={},
        lock=Lock(),
        consumed=False,
        state=Active(async_index_count={}),
    )
