from typing import override
from guzzi_flowable.flowable.flowable import Flowable
from guzzi_flowable.flowable_tree.state import State
from guzzi_flowable.flowable_tree.subscribe_args import SubscribeArgs
from guzzi_flowable.shared_context.shared_context import SharedContext
from guzzi_flowable.shared_context.state import SharedContextState


def share[S: State, A: SubscribeArgs, U, E](
    source: Flowable[S, A, U, E],
) -> SharedContext[Flowable[S, A, U, E]]:
    class FromSharedContext(SharedContext[Flowable[S, A, U, E]]):
        @override
        def apply(self, state: SharedContextState) -> tuple[SharedContextState, Flowable[S, A, U, E]]:
            id = state.count
            n_state = state.increase_count()
            subject = ColdSubject(id=id)

    return FromSharedContext()
