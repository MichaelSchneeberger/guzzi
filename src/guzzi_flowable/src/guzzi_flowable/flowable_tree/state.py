from abc import ABC
from dataclasses import dataclass

from guzzi_reactive_primitives.abc import BaseState, BaseStateImpl


class State(
    BaseState,
    ABC,
):
    pass


@dataclass(frozen=True)
class StateImpl(
    BaseStateImpl,
    State,
):
    pass

# @dataclass
# class StateImpl(ShareFlowableState, BaseState):
# # class StateImpl(AsyncShareFlowableState, ShareFlowableState, State):
#     item_scheduler: LoopLikeScheduler
#     default_scheduler: Scheduler
#     lambda_trace_logger: Logger
#     # rxbp_observer: Observer | None  # pyright: ignore[reportMissingTypeArgument]
#     share_flowable_count: dict[ShareFlowableNode[ShareFlowableState, Any, Any], int]  # pyright: ignore[reportExplicitAny]
#     share_virtual_count: dict[ShareFlowableNode[ShareFlowableState, Any, Any], int]  # pyright: ignore[reportExplicitAny]
#     share_observers: dict[ShareFlowableNode[ShareFlowableState, Any, Any], ShareObserver[Any, Any]]  # pyright: ignore[reportExplicitAny]
#     min_async_index: dict[ShareFlowableNode[ShareFlowableState, Any, Any], int]  # pyright: ignore[reportExplicitAny]
#     async_index: dict[ShareFlowableNode[ShareFlowableState, Any, Any], int]  # pyright: ignore[reportExplicitAny]
#     # async_share_observers_lock: Lock
#     # async_share_observers: dict[AsyncShareKey[Self, Any, Any], AsyncShareObserver[Any, Any]]  # pyright: ignore[reportExplicitAny]
#
#     @property
#     @override
#     def p_item_scheduler(self) -> LoopLikeScheduler:
#         return self.item_scheduler
#
#     @property
#     @override
#     def p_default_scheduler(self) -> Scheduler:
#         return self.default_scheduler
#
#     @property
#     @override
#     def p_lambda_trace_logger(self) -> Logger:
#         return self.lambda_trace_logger
#
#     @override
#     def update_item_scheduler(self, scheduler: LoopLikeScheduler) -> Self:
#         return replace(self, item_scheduler=scheduler)
#
#     # @property
#     # @override
#     # def p_rxbp_observer(self) -> Observer | None:  # pyright: ignore[reportMissingTypeArgument, reportUnknownParameterType]
#     #     return self.rxbp_observer  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
#     #
#     # @override
#     # def update_rxbp_observer(self, observer: Observer | None) -> Self:  # pyright: ignore[reportMissingTypeArgument, reportUnknownParameterType]
#     #     return replace(self, rxbp_observer=observer)
#
#     @property
#     @override
#     def p_share_flowable_count(self) -> dict[ShareFlowableNode[ShareFlowableState, Any, Any], int]:  # pyright: ignore[reportExplicitAny]
#         return self.share_flowable_count
#
#     @property
#     @override
#     def p_share_virtual_count(self) -> dict[ShareFlowableNode[ShareFlowableState, Any, Any], int]:   # pyright: ignore[reportExplicitAny]
#         return self.share_virtual_count
#
#     @property
#     @override
#     def p_min_async_index(self) -> dict[ShareFlowableNode[ShareFlowableState, Any, Any], int]:  # pyright: ignore[reportExplicitAny]
#         return self.min_async_index
#
#     @property
#     @override
#     def p_async_index(self) -> dict[ShareFlowableNode[ShareFlowableState, Any, Any], int]:   # pyright: ignore[reportExplicitAny]
#         return self.async_index
#
#     @property
#     @override
#     def p_share_observers(
#         self,
#     ) -> dict[ShareFlowableNode[ShareFlowableState, Any, Any], ShareObserver[Any, Any]]:   # pyright: ignore[reportExplicitAny]
#         return self.share_observers
#
#     # @property
#     # @override
#     # def p_async_share_observers_lock(self) -> Lock:
#     #     return self.async_share_observers_lock
#     #
#     # @property
#     # @override
#     # def p_async_share_observers(self) -> dict[AsyncShareKey[Self, Any, Any], AsyncShareObserver[Any, Any]]:   # pyright: ignore[reportExplicitAny]
#     #     return self.async_share_observers
#
#     @override
#     def update_shared_flowable_data[U, E](
#         self,
#         flowable_count: dict[ShareFlowableNode[ShareFlowableState, U, E], int] | None = None,
#         virtual_count: dict[ShareFlowableNode[ShareFlowableState, U, E], int] | None = None,
#         min_async_index: dict[ShareFlowableNode[ShareFlowableState, U, E], int] | None = None,
#         async_index: dict[ShareFlowableNode[ShareFlowableState, U, E], int] | None = None,
#         share_observers: tuple[ShareFlowableNode[ShareFlowableState, U, E], ShareObserver[U, E]] | None = None,
#     ) -> ShareFlowableState:
#         def gen_args():
#             if flowable_count is not None:
#                 yield 'share_flowable_count', flowable_count
#             if virtual_count is not None:
#                 yield 'share_virtual_count', virtual_count
#             if min_async_index is not None:
#                 yield 'min_async_index', min_async_index
#             if async_index is not None:
#                 yield 'async_index', async_index
#             if share_observers is not None:
#                 n_share_observers = self.share_observers | {share_observers[0]: share_observers[1]}
#                 yield 'share_observers', n_share_observers
#
#         return replace(self, **dict(gen_args()))
