
from collections.abc import Iterable
from statemonad.typing import StateMonad

from guzzi_reactive_primitives.typing import BaseState, BaseSubscribeArgs, MergeMixin

from guzzi_flowable.flowable_tree.subscription import FlowableSubscription
from guzzi_flowable_multicast.flowableconverter import FlowableConverter


type FlowableContext[S, A: MergeMixin, V, E] = StateMonad[
    S, FlowableConverter[S, A, V, E]
]
type SubscriptionContext[S: BaseState, A: BaseSubscribeArgs, V, E] = StateMonad[
    S, Iterable[FlowableSubscription[S, A, V, E]]
]
