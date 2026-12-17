
from collections.abc import Iterable
from guzzi_reactive_primitives.typing import BaseState, BaseSubscribeArgs, MergeMixin

from guzzi_flowable.flowable_tree.subscription import FlowableSubscription
from guzzi_multicast.multicast_tree.flowableconverter import FlowableConverter


type SharedFlowableContext[S, A: MergeMixin, V, E] = StateMonad[S, FlowableConverter[S, A, V, E]]
type SharedSubscriptionContext[S: BaseState, A: BaseSubscribeArgs, V, E] = StateMonad[S, Iterable[FlowableSubscription[S, A, V, E]]]
