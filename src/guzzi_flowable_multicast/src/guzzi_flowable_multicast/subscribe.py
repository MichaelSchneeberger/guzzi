from abc import ABC, abstractmethod
from collections.abc import Iterable
from dataclasses import dataclass

from guzzi_common.typing import ErrorTrace
from guzzi_reactive_primitives.abc import PreTreeTraversalMixin
from guzzi_contcert.typing import ContCert
from guzzi_reactive_primitives.typing import BaseState, BaseSubscribeArgs, ItemScheduler

from guzzi_flowable.flowable_tree.observer import Observer
from guzzi_flowable.flowable_tree.node import FlowableNode
from guzzi_flowable.flowable_tree.state import State
from guzzi_flowable.flowable_tree.subscribe_args import SubscribeArgs


class FlowableSubscription[S: BaseState, A: BaseSubscribeArgs](
    PreTreeTraversalMixin[S, A], ABC
):
    @abstractmethod
    def apply(self, state: S, args: A) -> S: ...


def subscribe(
    subscriptions: Iterable[FlowableSubscription[State, SubscribeArgs]],
    args: SubscribeArgs,
    state: State,
):
    for subscription in subscriptions:
        state = subscription.discover(state)

    for subscription in subscriptions:
        state = subscription.assign(state, args)

    cert = [None]

    def scheduler_callable(item_scheduler: ItemScheduler, state=state) -> ContCert:
        for subscription in subscriptions:
            state = subscription.apply(
                state=state,
                args=args,
            )
        return cert[0]

    match state.p_item_scheduler.schedule(
        callable=scheduler_callable,
        virtual_count=1,
        async_index=1,
        cancellation=None,
    ):
        case ContCert() as c:
            cert[0] = c

        case ErrorTrace() as error:
            c = state.p_contcert_logger.error(msg=error.format(), virtual_count=1, async_index=1)
            cert[0] = c
