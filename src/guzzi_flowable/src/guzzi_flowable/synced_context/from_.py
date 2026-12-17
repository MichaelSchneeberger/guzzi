# from typing import override
#
# import statemonad
# from statemoand.typing import StateMonad
#
# from guzzi_reactive_primitives.typing import BaseSubscribeArgs, MergeMixin
# from guzzi_flowable.typing import FlowableNode
# from guzzi_flowable.flowable_tree.fan_out.share.key import ShareFlowableKey
# from guzzi_flowable.flowable_tree.fan_out.share.flowable import init_share_flowable_node
# from guzzi_flowable.flowable_tree.fan_out.share.subscription_state import ShareFlowableState
# from guzzi_flowable.synced_context.shared_context import SharedContext
# from guzzi_flowable.synced_context.state import SharedContextState
#
#
# def from_flowable[S, A: MergeMixin, U, E](
#     source: FlowableNode[S, A, U, E],
# ) -> SharedContext[S, A, U, E]:
#     statemonad.from_(source)
#
#     # class FromContext(SharedContext[S, A, U, E]):
#     #     @override
#     #     def apply(self, state: SharedContextState) -> tuple[SharedContextState, FlowableNode[S, A, U, E]]:
#     #         return state, source
#     #
#     # return FromContext()
#
#
# def share[S: ShareFlowableState, A: BaseSubscribeArgs, U, E](
#     source: FlowableNode[S, A, U, E],
# ) -> SharedContext[S, A, U, E]:
#     class FromSharedContext(SharedContext[S, A, U, E]):
#         @override
#         def apply(self, state: SharedContextState) -> tuple[SharedContextState, FlowableNode[S, A, U, E]]:
#             id = state.count
#             n_state = state.increase_count()
#             key = ShareFlowableKey(id=id)
#             flowable = init_share_flowable_node(child=source, key=key)
#             return n_state, flowable
#
#     return FromSharedContext()
#
