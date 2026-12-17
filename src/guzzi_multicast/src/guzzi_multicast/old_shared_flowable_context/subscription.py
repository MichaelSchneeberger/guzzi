from dataclasses import dataclass

from guzzi_reactive_primitives.abc import MergeMixin

from guzzi_flowable.flowable_tree.observer import Observer
from guzzi_flowable.flowable_tree.node import FlowableNode
from guzzi_flowable.flowable_tree.subscribe_args import SubscribeArgs
from guzzi_flowable.flowable_tree.subscription import FlowableSubscription
from guzzi_multicast.shared_context.shared_context import SharedContext
from guzzi_multicast.shared_context.state import SharedContextState

@dataclass(frozen=True)
class SharedContextSubscription[S, A: MergeMixin, U, E]:
    source: SharedContext[S, A, U, E]
    args: SubscribeArgs
    observer: Observer[U, E]

    def apply(self, state: SharedContextState):
        state, flowable = self.source.apply(state)

        subscription = FlowableSubscription(
            source=flowable,
            args=self.args,
            observer=self.observer,
        )

        return state, subscription
