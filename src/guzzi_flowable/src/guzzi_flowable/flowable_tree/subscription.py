from abc import ABC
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


class FlowableSubscription[S: BaseState, A: BaseSubscribeArgs](PreTreeTraversalMixin[S, A], ABC):
    @abstractmethod
    def apply(self, state: S, args: A) -> S:
        ...



# # TODO: Move this to guzzi_flowable_mutlicast
# @dataclass(frozen=True)
# class FlowableSubscriptionOld[S: BaseState, A: BaseSubscribeArgs, U, E]:
#
#     source: FlowableNode[S, A, U, E]
#     args: A
#     observer: Observer[U, E]
#
#     # TODO: Implement disover and assign methods
#
#     def apply(self, state: S):
#         state = self.source.discover(state)
#         state = self.source.assign(state, self.args)
#
#         # TODO: schedule only once when subscribing to a list of subscriptions
#         def scheduler_callable(item_scheduler: ItemScheduler) -> ContCert:
#             _, result = self.source.unsafe_subscribe(
#                 state=state,
#                 observer=self.observer,
#                 args=self.args,
#             )
#             return result.certificate
#
#         _ = state.p_item_scheduler.schedule(
#             callable=scheduler_callable,
#             virtual_count=self.args.p_virtual_count,
#             async_index=self.args.p_async_index,
#             cancellation=None,
#         )
#
#         return state




def subscribe(
    subscriptions: Iterable[FlowableSubscription[State, SubscribeArgs]],
    args: SubscribeArgs,
    state: State,
) -> State:
    for subscription in subscriptions:
        state = subscription.discover(state)

    for subscription in subscriptions:
        state = subscription.assign(state, args)

    def scheduler_callable(item_scheduler: ItemScheduler) -> ContCert:
        for subscription in subscriptions:
            _, result = subscription.apply(
                state=state,
                args=args,
            )
        return result.certificate

    match state.p_item_scheduler.schedule(
        callable=scheduler_callable,
        virtual_count=args.p_virtual_count,
        async_index=args.p_async_index,
        cancellation=None,
    ):
        case ContCert():
            pass

        case ErrorTrace():
            pass

