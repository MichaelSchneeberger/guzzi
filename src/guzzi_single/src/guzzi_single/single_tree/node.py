from abc import ABC, abstractmethod
from typing import TypeVar, override

from guzzi_common.typing import ErrorTrace
from guzzi_contcert.typing import ContCert
from guzzi_reactive_primitives.abc import (
    DiscoverAndAssignNode,
    DiscoverAndAssignValue,
    LeaveNode,
    OneToOneNode,
)
from guzzi_reactive_primitives.discover_and_assign import FanInNode
from guzzi_reactive_primitives.typing import BaseState, BaseSubscribeArgs, ItemScheduler
from guzzi_reactive_primitives.cancellable import init_cancellation_state

from guzzi_single.single_tree.observer import Observer
from guzzi_reactive_primitives.subscription_result import (
    SubscriptionResult,
    init_subscription_result,
)

A = TypeVar("A", contravariant=True)

E = TypeVar("E", contravariant=True)


class SingleNode[S, A: DiscoverAndAssignValue, U, E](DiscoverAndAssignNode[S, A], ABC):
    @abstractmethod
    def subscribe(
        self,
        state: S,
        observer: Observer[U, E],
        args: A,
    ) -> tuple[S, SubscriptionResult]: ...


class SingleLeave[S: BaseState, A: BaseSubscribeArgs, U, E](
    SingleNode[S, A, U, E],
    LeaveNode[S, A],
    ABC,
):
    @abstractmethod
    def _subscribe(
        self,
        state: S,
        observer: Observer[U, E],
        args: A,
        item_scheduler: ItemScheduler,
    ) -> ContCert: ...

    @override
    def subscribe(
        self,
        state: S,
        observer: Observer[U, E],
        args: A,
    ) -> tuple[S, SubscriptionResult]:
        cancellation = init_cancellation_state()

        def subscription_callable(item_scheduler: ItemScheduler):
            return self._subscribe(
                state=state,
                observer=observer,
                args=args,
                item_scheduler=item_scheduler,
            )

        schedule_result = state.p_item_scheduler.schedule(
            callable=subscription_callable,
            virtual_count=args.p_virtual_count,
            async_index=args.p_async_index,
            cancellation=cancellation,
        )

        match schedule_result:
            case ContCert() as cert:
                pass
            case ErrorTrace() as err:
                cert = state.p_contcert_logger.error(
                    msg=err.format(),
                    virtual_count=args.p_virtual_count,
                    async_index=args.p_async_index,
                )

        return state, init_subscription_result(
            certificate=cert,
            cancellable=cancellation,
        )


class SingleChildSingleNode[S, A: DiscoverAndAssignValue, U, V, E0, E1](
    SingleNode[S, A, V, E1], OneToOneNode[S, A], ABC
):
    """
    Represents a continuation monad node with a single child.
    """



class MultiChildrenSingleNode[S, A: DiscoverAndAssignValue, U, V, E](
    SingleNode[S, A, V, E],
    FanInNode[S, A],
    ABC,
):
    """
    Represents a state monad node with two children.
    """
