from abc import ABC, abstractmethod
from dataclasses import dataclass, replace
from logging import Logger
from threading import Lock
from typing import Self, override

from guzzi_common.error_trace import capture_error_trace
from guzzi_common.typing import ErrorTrace
from guzzi_reactive_primitives.abc import FanOutNode, FanOutState
from guzzi_reactive_primitives.impl import FanOutStateImpl
from guzzi_reactive_primitives.typing import Cancellable, ItemScheduler

from guzzi_contcert import init_composite_contcert, merge, take
from guzzi_contcert.typing import ContCert, ContCertLogger
from guzzi_single.single_tree.base_state import BaseState
from guzzi_single.single_tree.base_subscribe_args import BaseSubscribeArgs
from guzzi_single.single_tree.node import SingleChildSingleNode, SingleNode
from guzzi_single.single_tree.notifications import (
    Notification,
    OnError,
    OnSuccess,
)
from guzzi_single.single_tree.observer import Observer
from guzzi_single.single_tree.subscription_result import (
    SubscriptionResult,
    init_subscription_result,
)


# States
########


class ShareState: ...


@dataclass(frozen=True, slots=True)
class UnsubscribedState(ShareState): ...


@dataclass(frozen=True, slots=True)
class ActiveState(ShareState):
    subscribed_ids: set[int]
    cancelled_ids: set[int]


@dataclass(frozen=True, slots=True)
class Terminated(ShareState):
    pass


@dataclass(frozen=True, slots=True)
class Cancelled(ShareState):
    cancelled_ids: set[int]


@dataclass(frozen=True, slots=True)
class Error(ShareState):
    msg: str


# Transitions
#############


def init_state():
    return UnsubscribedState()


def on_subscribe_transition(state: ShareState, subscribed_ids: set[int]):
    match state:
        case UnsubscribedState():
            return ActiveState(
                subscribed_ids=subscribed_ids,
                cancelled_ids=set(),
            )

        case _:
            return Error(f"Unexpected state {state}")


def on_success_transition(state: ShareState):
    match state:
        case ActiveState():
            return Terminated()

        case Cancelled():
            return state

        case _:
            return Error(f"Unexpected state {state}")


def on_error_transition(state: ShareState):
    match state:
        case ActiveState():
            return Terminated()

        case Cancelled():
            return state

        case _:
            return Error(f"Unexpected state {state}")


def on_cancel_transition(state: ShareState, id: int):
    match state:
        case ActiveState(
            subscribed_ids=subscribed_ids,
            cancelled_ids=cancelled_ids,
        ):
            n_subscribeded_ids = subscribed_ids - {id}
            n_cancelled_ids = cancelled_ids | {id}

            if n_subscribeded_ids:
                return ActiveState(
                    subscribed_ids=n_subscribeded_ids,
                    cancelled_ids=n_cancelled_ids,
                )
            else:
                return Cancelled(cancelled_ids=n_cancelled_ids)

        case Terminated():
            return state

        case _:
            return Error(f"Unexpected state {state}")


@dataclass
class ShareSharedMemory[U, E]:
    # virtual_count_partition: dict[int, int]
    virtual_count: int
    async_index: int
    contcert_logger: ContCertLogger
    error_logger: Logger

    subscription_certificate: ContCert | None
    observers: dict[int, Observer[U, E]]
    certificates: dict[int, ContCert]
    # cancelled_certificate: ContCert
    state: ShareState
    state_lock: Lock


@dataclass(frozen=True)
class ShareObserver[U, E](Observer[U, E]):
    shared: ShareSharedMemory[U, E | Exception]

    @override
    def notify(self, notification: Notification[U, E]) -> ContCert:
        match notification:
            case OnSuccess():
                with self.shared.state_lock:
                    p_state = self.shared.state
                    self.shared.state = on_success_transition(p_state)

                match p_state:
                    case ActiveState():

                        def gen_certs():
                            for id in p_state.subscribed_ids:
                                yield self.shared.observers[id].notify(notification)

                            for id in p_state.cancelled_ids:
                                yield self.shared.certificates[id]

                        return init_composite_contcert(underlying=list(gen_certs()))
                        # match merge(gen_certs()):
                        #     case ContCert() as cert:
                        #         return cert
                        #
                        #     case ErrorTrace() as error:
                        #         return self.shared.contcert_logger.error(
                        #             msg=error.format(),
                        #             virtual_count=self.shared.virtual_count,
                        #             async_index=self.shared.async_index,
                        #         )

                    case Cancelled():

                        def gen_certs():
                            for id in p_state.cancelled_ids:
                                yield self.shared.certificates[id]

                        return init_composite_contcert(underlying=list(gen_certs()))
                    #     match self.shared.cancelled_certificate:
                    #         case ContCert() as cert:
                    #             return cert
                    #
                    #         case None:
                    #             error = capture_error_trace(
                    #                 msg="Unexpected cancelled certificates"
                    #             )
                    #             return self.shared.contcert_logger.error(
                    #                 msg=error.format(),
                    #                 virtual_count=self.shared.virtual_count,
                    #                 async_index=self.shared.async_index,
                    #             )

                    case Error(msg):
                        error = capture_error_trace(msg=msg)
                        return self.shared.contcert_logger.error(
                            msg=error.format(),
                            virtual_count=self.shared.virtual_count,
                            async_index=self.shared.async_index,
                        )

            case OnError():
                with self.shared.state_lock:
                    p_state = self.shared.state
                    self.shared.state = on_success_transition(p_state)

                match p_state:
                    case ActiveState():

                        def gen_certs():
                            for id in p_state.subscribed_ids:
                                yield self.shared.observers[id].notify(notification)

                            for id in p_state.cancelled_ids:
                                yield self.shared.certificates[id]

                        return init_composite_contcert(underlying=list(gen_certs()))
                        # for id in subscribed_ids:
                        #     return self.observers[id].notify(notification)

                    case Cancelled():

                        def gen_certs():
                            for id in p_state.cancelled_ids:
                                yield self.shared.certificates[id]

                        return init_composite_contcert(underlying=list(gen_certs()))
                        # match self.shared.cancelled_certificate:
                        #     case ContCert() as cert:
                        #         return cert
                        #
                        #     case None:
                        #         error = capture_error_trace(
                        #             msg="Unexpected cancelled certificates"
                        #         )
                        #         return self.shared.contcert_logger.error(
                        #             msg=error.format(),
                        #             virtual_count=self.shared.virtual_count,
                        #             async_index=self.shared.async_index,
                        #         )

                    case Error(msg):
                        error = capture_error_trace(msg=msg)
                        return self.shared.contcert_logger.error(
                            msg=error.format(),
                            virtual_count=self.shared.virtual_count,
                            async_index=self.shared.async_index,
                        )


@dataclass(frozen=True)
class ShareCancellable[U, E](Cancellable):
    shared: ShareSharedMemory[U, E]
    id: int

    @override
    def cancel(
        self,
        certificate: ContCert,
        item_scheduler: ItemScheduler,
    ) -> None:
        with self.shared.state_lock:
            p_state = self.shared.state
            self.shared.state = on_cancel_transition(p_state, id=self.id)

            match p_state:
                case ActiveState():
                    return

                case Cancelled():

                    def gen_certs():
                        for id in p_state.cancelled_ids:
                            yield self.shared.certificates[id]

                    return init_composite_contcert(underlying=list(gen_certs()))
                    # match merge(self.shared.certificates):
                    #     case ContCert() as cert:
                    #         self.shared.certificates = cert
                    #
                    #     case ErrorTrace() as error:
                    #         return self.shared.error_logger.error(
                    #             msg=error.format(),
                    #         )

                case Terminated():
                    return

                case Error(msg=msg):
                    error = capture_error_trace(msg=msg)
                    self.shared.error_logger.error(error.format())


class ShareSingleState(FanOutState, ABC):
    @property
    @abstractmethod
    def p_share_single_observers(  # pyright: ignore[reportUnknownParameterType]
        self,
    ) -> dict[ShareSingleNode, ShareObserver]:  # pyright: ignore[reportMissingTypeArgument]
        """
        Dictionary containing all shared Flowable nodes that are encountered during the subscription process.
        It maps the shared Flowable node to its observer created when first subscribing.
        When subscribing multiple times to the same Flowable node, the observer is used that is stored in the
        dictionary.

        This dictionary is modified during the subscription of a Flowable.
        """

    @abstractmethod
    def update_share_single_observers(
        self,
        value: dict[ShareSingleNode, ShareObserver],  # pyright: ignore[reportMissingTypeArgument]
    ) -> Self: ...


@dataclass(frozen=True)
class ShareSingleStateImpl(FanOutStateImpl, ShareSingleState):
    share_single_observers: dict[ShareSingleNode, ShareObserver]  # pyright: ignore[reportMissingTypeArgument]

    @property
    @override
    def p_share_single_observers(  # pyright: ignore[reportUnknownParameterType]
        self,
    ) -> dict[ShareSingleNode, ShareObserver]:  # pyright: ignore[reportMissingTypeArgument]
        return self.share_single_observers

    def update_share_single_observers(
        self,
        value: dict[ShareSingleNode, ShareObserver],  # pyright: ignore[reportMissingTypeArgument]
    ) -> Self:
        return replace(self, share_single_observers=value)


@dataclass(frozen=True)
class ShareSingleNode[S: ShareSingleState, A: BaseSubscribeArgs, U, E](
    SingleChildSingleNode[S, A, U, U, E, E | Exception],
    FanOutNode[S],
):
    child: SingleNode[S, A, U, E]

    @override
    def __str__(self) -> str:
        return f"share({self.child})"

    """ Implement abstract methods from SingleNode """

    @property
    @override
    def p_child(self) -> SingleNode[S, A, U, E]:
        return self.child

    @override
    def subscribe(
        self,
        state: S,
        observer: Observer[U, E | Exception],
        args: A,
    ) -> tuple[S, SubscriptionResult]:
        virtual_count, async_index = state.p_fanout_assign[self]

        if self not in state.p_share_single_observers:
            id = 0

            shared = ShareSharedMemory[U, E | Exception](
                virtual_count=args.p_virtual_count,
                async_index=args.p_async_index,
                contcert_logger=state.p_contcert_logger,
                error_logger=state.p_error_logger,
                subscription_certificate=None,
                observers={},
                certificates={},
                # cancelled_certificate=None,
                state=init_state(),
                state_lock=Lock(),
            )

            share_observer = ShareObserver(
                shared=shared,
            )

            n_state = state.update_share_single_observers(
                value=state.p_share_single_observers | {self: share_observer},
            )

            n_args = args.update_basics(
                virtual_count=virtual_count,
                async_index=async_index,
            )

            n_state, result = self.child.subscribe(
                state=n_state,
                observer=share_observer,
                args=n_args,
            )

            shared.subscription_certificate = result.certificate
            shared.state = on_subscribe_transition(shared.state, set(range(state.p_fanout_discover[self])))

        else:
            share_observer = state.p_share_single_observers[self]
            shared = share_observer.shared
            id = len(shared.observers)
            n_state = state

        shared.observers[id] = observer

        match take(shared.subscription_certificate, args.p_virtual_count):
            case (ContCert(), ContCert()) as result: #as (certificate, shared.subscription_certificate):
                (certificate, shared.subscription_certificate) = result

            case ErrorTrace() as error:
                certificate = state.p_contcert_logger.error(
                    error.format(),
                    virtual_count=args.p_virtual_count,
                    async_index=async_index,
                )

        cancellable = ShareCancellable(
            id=id,
            shared=shared,
        )

        return n_state, init_subscription_result(
            certificate=certificate,
            cancellable=cancellable,
        )
