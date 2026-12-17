from collections.abc import Iterable
from typing import override

from guzzi_reactive_primitives.subscription_result import init_subscription_result
from guzzi_reactive_primitives.typing import BaseState, MergeMixin, SubscriptionResult

from guzzi_flowable.flowable_tree.subscription import FlowableSubscription
from guzzi_flowable.typing import FlowableNode
from guzzi_multicast.multicast_tree.flowableconverter import (
    EmptyFlowableConverter,
    FlowableConverter,
)
from guzzi_multicast.multicast_tree.node import MulticastNode
from guzzi_multicast.multicast_tree.notifications import init_on_next_and_complete
from guzzi_multicast.multicast_tree.observer import Observer
from guzzi_multicast.multicast_tree.typing import (
    SharedFlowableContext,
    SharedSubscriptionContext,
)
from guzzi_multicast.shared_flowable_context.shared_context import SharedContext

# type SharedFlowable[S, A: MergeMixin, V, E] = StateMonad[S, FlowableConverter[S, A, V, E]]
# type SharedSubscription[S, A: MergeMixin, V, E] = StateMonad[S, FlowableSubscription[S, A, V, E]]

# type U[S, A: MergeMixin, V, E] = SharedFlowableContext[S, A, V, E]
# type R[S, A: MergeMixin, V, E] = Iterable[SharedSubscriptionContext[S, A, V, E]]


class FromFlowable[S: BaseState, A: MergeMixin, V, E](
    MulticastNode[S, A, U[S, A, V, E], R[S, A, V, E], E],
):
    @override
    def get_lift_index(self) -> int:
        return 0

    @override
    def unsafe_subscribe(
        self,
        state: S,
        observer: Observer[U[S, A, V, E], R[S, A, V, E], E],
        args: A,
    ) -> tuple[S, SubscriptionResult]:

        converter = EmptyFlowableConverter()
        context = statemonad.from_(converter)
        sub_synced_context, cert = observer.notify_next_and_complete(
            init_on_next_and_complete(
                item=context,
                item_scheduler=state.p_item_scheduler,
            )
        )

        shared_context = SyncedContextState(count=0)
        # assigns an ID to every synced fan_out node
        _, subscriptions = sub_synced_context.apply(shared_context)

        for s in subscriptions:
            state = s.apply(state)

        return state, init_subscription_result(
            certificate=cert,
            cancellable=None,
        )
