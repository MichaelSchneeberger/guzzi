from __future__ import annotations
from abc import ABC, abstractmethod

from typing import Any, Self

from guzzi_reactive_primitives.abc import BaseState, FanOutState

from guzzi_flowable.flowable_tree.fan_out.share.key import ShareFlowableKey
from guzzi_flowable.flowable_tree.fan_out.share.observer import ShareObserver


class ShareFlowableState(BaseState, FanOutState, ABC):
    @property
    @abstractmethod
    def p_share_flowable_observers(
        self,
    ) -> dict[ShareFlowableKey, ShareObserver[Any, Any]]:  # pyright: ignore[reportExplicitAny]
        """
        Dictionary containing all shared Flowable nodes that are encountered during the subscription process.
        It maps the shared Flowable node to its observer created when first subscribing.
        When subscribing multiple times to the same Flowable node, the observer is used that is stored in the
        dictionary.

        This dictionary is modified during the subscription of a Flowable.
        """

    @abstractmethod
    def update_share_flowable_observers(
        self,
        value: dict[ShareFlowableKey, ShareObserver[Any, Any]],  # pyright: ignore[reportExplicitAny]
    ) -> Self: ...


# class ShareFlowableState(BaseState, ABC):
#     @property
#     @abstractmethod
#     def p_share_flowable_count(
#         self,
#     ) -> dict[ColdShareKey, int]: ...
#
#     @property
#     @abstractmethod
#     def p_share_virtual_count(
#         self,
#     ) -> dict[ColdShareKey, int]: ...
#
#     @property
#     @abstractmethod
#     def p_share_async_index(
#         self,
#     ) -> dict[ColdShareKey, int]: ...
#
#     @property
#     @abstractmethod
#     def p_share_observers(
#         self,
#     ) -> dict[ColdShareKey, ShareObserver[Any, Any]]:  # pyright: ignore[reportExplicitAny]
#         """
#         Dictionary containing all shared Flowable nodes that are encountered during the subscription process.
#         It maps the shared Flowable node to its observer created when first subscribing.
#         When subscribing multiple times to the same Flowable node, the observer is used that is stored in the
#         dictionary.
#
#         This dictionary is modified during the subscription of a Flowable.
#         """

# def flatten(self, scheduler: ItemScheduler) -> Self:
#     state = self.update_item_scheduler(scheduler)
#     return state.update_
# state = self.update_

# @abstractmethod
# def update_shared_flowable_data[A: BaseSubscribeArgs, U, E](
#     self,
#     flowable_count: dict[ShareFlowableNode[Self, A, U, E], int] | None = None,
#     virtual_count: dict[ShareFlowableNode[Self, A, U, E], int] | None = None,
#     async_index: dict[ShareFlowableNode[Self, A, U, E], int] | None = None,
#     share_observers: tuple[ShareFlowableNode[Self, A, U, E], ShareObserver[U, E]]
#     | None = None,
# ) -> Self: ...
