from dataclasses import dataclass
from logging import Logger
from threading import Lock
from typing import override

from guzzi_common.error_trace import capture_error_trace
from guzzi_reactive_primitives.abc import DefaultNode
from guzzi_reactive_primitives.typing import Cancellable, ItemScheduler

from guzzi_contcert.typing import ContCert, ContCertLogger
from guzzi_single.single_tree.base_state import BaseState
from guzzi_single.single_tree.base_subscribe_args import BaseSubscribeArgs
from guzzi_single.single_tree.node import MultiChildrenSingleNode, SingleNode
from guzzi_single.single_tree.notifications import (
    Notification,
    OnError,
    OnSuccess,
    init_on_success,
)
from guzzi_single.single_tree.observer import Observer
from guzzi_single.single_tree.subscription_result import (
    SubscriptionResult,
    init_subscription_result,
)


# States
########


class ZipState: ...


@dataclass(frozen=True, slots=True)
class UnsubscribedState(ZipState): ...


@dataclass(frozen=True, slots=True)
class ActiveState(ZipState):
    requested_ids: set[int]


@dataclass(frozen=True, slots=True)
class Terminated(ZipState):
    """Flowable either completed, errored, or cancelled"""

    requested_ids: set[int]


@dataclass(frozen=True, slots=True)
class Cancelled(ZipState):
    """Flowable either completed, errored, or cancelled"""

    assigned_ids: dict[int, int]


@dataclass(frozen=True, slots=True)
class Error(ZipState):
    msg: str


# Transitions
#############


def init_state():
    return UnsubscribedState()


def on_subscribe_transition(state: ZipState, n_upstream: int):
    match state:
        case UnsubscribedState():
            requested_ids = set(range(n_upstream))
            return ActiveState(requested_ids=requested_ids)
        case _:
            return Error(f"Unexpected state {state}")


def on_success_transition(state: ZipState, id: int):
    match state:
        case ActiveState(
            requested_ids=requested_ids,
        ):
            if id not in requested_ids:
                return Error(f"{id} not contained in {requested_ids}")

            n_requested_ids = requested_ids - {id}

            if len(n_requested_ids) == 0:
                return Terminated(requested_ids=set())

            else:
                return ActiveState(
                    requested_ids=n_requested_ids,
                )

        case Terminated():
            return state

        case _:
            return Error(f"Unexpected state {state}")


def on_error_transition(state: ZipState, id: int):
    match state:
        case (
            ActiveState(
                requested_ids=requested_ids,
            )
            | Terminated(requested_ids=requested_ids)
        ):
            if id not in requested_ids:
                return Error(f"{id} not contained in {requested_ids}")

            n_requested_ids = requested_ids - {id}

            return Terminated(requested_ids=n_requested_ids)

        case _:
            return Error(f"Unexpected state {state}")


def on_cancel_transition(state: ZipState):
    match state:
        case (
            ActiveState(
                requested_ids=requested_ids,
            )
            | Terminated(requested_ids=requested_ids)
        ):
            n_assigned_ids = {id: idx for idx, id in enumerate(requested_ids)}

            return Cancelled(assigned_ids=n_assigned_ids)

        case _:
            return Error(f"Unexpected state {state}")


@dataclass
class SharedZipMemory[U, E]:
    observer: Observer[list[U], E]
    certificates: list[ContCert]
    state: ZipState
    state_lock: Lock
    items: list[U]
    # items_lock: Lock
    virtual_count: int
    async_index: int
    contcert_logger: ContCertLogger
    error_logger: Logger


@dataclass(frozen=True)
class ZipObserver[U, E](Observer[U, E]):
    id: int
    shared: SharedZipMemory[U, E | Exception]

    @override
    def notify(self, notification: Notification[U, E]) -> ContCert:
        match notification:
            case OnSuccess():
                # with self.shared.items_lock:
                self.shared.items[self.id] = notification.p_item

                with self.shared.state_lock:
                    state = on_success_transition(self.shared.state, self.id)
                    self.shared.state = state

                match state:
                    case ActiveState():
                        idx = len(state.requested_ids) - 1
                        return self.shared.certificates[idx]

                    case Terminated():
                        return self.shared.observer.notify(
                            init_on_success(
                                item=self.shared.items,
                                item_scheduler=notification.p_item_scheduler,
                            )
                        )

                    case Error(msg):
                        error = capture_error_trace(msg=msg)
                        return self.shared.contcert_logger.error(
                            msg=error.format(),
                            virtual_count=self.shared.virtual_count,
                            async_index=self.shared.async_index,
                        )

            case OnError():
                with self.shared.state_lock:
                    state = self.shared.state
                    self.shared.state = on_success_transition(state, self.id)

                match state:
                    case ActiveState():
                        return self.shared.observer.notify(notification)

                    case Terminated():
                        idx = len(state.requested_ids)
                        return self.shared.certificates[idx]

                    case Error(msg):
                        raise Exception(msg)


@dataclass(frozen=True)
class ZipCancellable[U, E](Cancellable):
    shared: SharedZipMemory[U, E]
    upstream: list[Cancellable]

    @override
    def cancel(
        self,
        certificate: ContCert,
        item_scheduler: ItemScheduler,
    ):
        with self.shared.state_lock:
            state = on_cancel_transition(self.shared.state)
            self.shared.state = state

        match state:
            case Cancelled():
                for id, idx in state.assigned_ids.items():
                    self.upstream[id].cancel(
                        certificate=self.shared.certificates[idx],
                        item_scheduler=item_scheduler,
                    )

            case Error(msg=msg):
                error = capture_error_trace(msg=msg)
                self.shared.error_logger.error(error.format())


@dataclass
class Zip[S: BaseState, A: BaseSubscribeArgs, U, E](
    MultiChildrenSingleNode[S, A, U, list[U], E | Exception],
):
    children: tuple[SingleNode[S, A, U, E], ...]

    @override
    def __str__(self) -> str:
        return f"zip({self.children})"

    """ Implement abstract methods from SingleNode """

    @property
    @override
    def p_children(self) -> tuple[SingleNode[S, A, U, E], ...]:
        return self.children

    @override
    def subscribe(
        self,
        state: S,
        observer: Observer[list[U], E | Exception],
        args: A,
    ) -> tuple[S, SubscriptionResult]:

        shared = SharedZipMemory[U, E | Exception](
            observer=observer,
            certificates=None,  # pyright: ignore[reportArgumentType]
            state=init_state(),
            state_lock=Lock(),
            items=[None for _ in self.children],
            # items_lock=Lock(),
            virtual_count=args.p_virtual_count,
            async_index=args.p_async_index,
            contcert_logger=state.p_contcert_logger,
            error_logger=state.p_error_logger,
        )

        # def gen_certificates():
        certs: list[ContCert] = []
        cancellables: list[Cancellable] = []
        for id, child in enumerate(self.children):
            n_observer = ZipObserver[U, E](
                id=id,
                shared=shared,
            )

            state, result = child.subscribe(
                state=state,
                observer=n_observer,
                args=args,
            )
            certs.append(result.certificate)
            cancellables.append(result.cancellable)

        shared.certificates = certs[1:]

        with shared.state_lock:
            shared.state = on_subscribe_transition(
                state=shared.state,
                n_upstream=len(self.children),
            )

        cancellable = ZipCancellable(
            shared=shared,
            upstream=cancellables,
        )

        return state, init_subscription_result(
            certificate=certs[0],
            cancellable=cancellable,
        )
