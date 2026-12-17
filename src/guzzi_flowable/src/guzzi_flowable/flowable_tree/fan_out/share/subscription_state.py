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

