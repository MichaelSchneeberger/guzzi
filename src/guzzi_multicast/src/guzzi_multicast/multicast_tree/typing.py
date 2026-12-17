from dataclasses import dataclass
from guzzi_contcert.typing import ContCert
from guzzi_reactive_primitives.typing import BaseState, BaseSubscribeArgs, ItemScheduler

from guzzi_multicast.multicast_tree.observer import Observer
from guzzi_multicast.multicast_tree.node import MulticastNode
from guzzi_multicast.multicast_tree.state import State
from guzzi_multicast.multicast_tree.subscribe_args import SubscribeArgs


@dataclass(frozen=True)
class MulticastSubscription[S: BaseState, A: BaseSubscribeArgs, U, E]:

    source: MulticastNode[S, A, U, E]
    args: A
    observer: Observer[U, E]

    def apply(self, state: S):
        state = self.source.discover(state)
        state = self.source.assign(state, self.args)

        def scheduler_callable(item_scheduler: ItemScheduler) -> ContCert:
            _, result = self.source.unsafe_subscribe(
                state=state,
                observer=self.observer,
                args=self.args,
            )
            return result.certificate

        _ = state.p_item_scheduler.schedule(
            callable=scheduler_callable,
            virtual_count=self.args.p_virtual_count,
            async_index=self.args.p_async_index,
            cancellation=None,
        )

        return state




def subscribe[U, E](
    source: FlowableNode[State, SubscribeArgs, U, E],
    args: SubscribeArgs,
    observer: Observer[U, E],
):
    return FlowableSubscription(
        source=source,
        args=args,
        observer=observer,
    )

    # def from_state(state: State):
    #     state = source.discover(state)
    #     state = source.assign(state, args)
    #
    #     def scheduler_callable(item_scheduler: ItemScheduler) -> ContCert:
    #         _, result = source.unsafe_subscribe(
    #             state=state,
    #             observer=observer,
    #             args=args,
    #         )
    #         return result.certificate
    #
    #     _ = state.p_item_scheduler.schedule(
    #         callable=scheduler_callable,
    #         virtual_count=args.p_virtual_count,
    #         async_index=args.p_async_index,
    #         cancellation=None,
    #     )
    #
    #     return state
    #
    # return from_state

