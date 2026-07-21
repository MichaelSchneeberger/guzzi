from __future__ import annotations

from dataclasses import dataclass
from typing import override

import guzzi_single as gs
from guzzi_contcert.typing import ContCert
from guzzi_flowable.flowable_tree.notifications import (
    Notification,
    OnNext,
    OnNextAndComplete,
    OnCompleted,
    OnError,
    init_on_next_and_complete,
)

from guzzi_flowable.flowable_tree.base_state import BaseState
from guzzi_flowable.flowable_tree.observer import Observer
from guzzi_flowable.flowable_tree.base_subscribe_args import BaseSubscribeArgs
from guzzi_flowable.flowable_tree.subscription_result import SubscriptionResult
from guzzi_flowable.flowable_tree.node import FlowableNode, SingleChildFlowableNode


@dataclass
class ToListObserver[U, E](Observer[U, E]):
    observer: Observer[list[U], E]
    acc: list[U]

    @override
    def notify(
        self,
        notification: Notification[U, E],
    ) -> ContCert:
        match notification:
            case OnNext():
                self.acc.append(notification.p_item)
                return notification.p_observer.notify(
                    gs.init_on_success(
                        item=None,
                        trampoline=notification.p_trampoline,
                        item_scheduler=notification.p_item_scheduler,
                    )
                )

            case OnNextAndComplete():
                self.acc.append(notification.p_item)
                return self.observer.notify(
                    init_on_next_and_complete(
                        item=self.acc,
                        trampoline=notification.p_trampoline,
                        item_scheduler=notification.p_item_scheduler,
                    )
                )

            case OnCompleted():
                return self.observer.notify(
                    init_on_next_and_complete(
                        item=self.acc,
                        trampoline=notification.p_trampoline,
                        item_scheduler=notification.p_item_scheduler,
                    )
                )

            case OnError():
                return self.observer.notify(notification)

@dataclass
class BatchedObserver[U, E](Observer[U, E]):
    observer: Observer[list[U], E]
    size: int
    acc: list[U]

    @override
    def notify(
        self,
        notification: Notification[U, E],
    ) -> ContCert:
        match notification:
            case OnNext():
                self.acc.append(notification.p_item)

                if len(self.acc) == self.size:
                    batched = self.acc
                    self.acc = []
                    return self.observer.notify(
                        notification.update_item(
                            item=batched,
                        )
                    )

                else:
                    return notification.p_observer.notify(
                        gs.init_on_success(
                            item=None,
                            trampoline=notification.p_trampoline,
                            item_scheduler=notification.p_item_scheduler,
                        )
                    )

            case OnNextAndComplete():
                self.acc.append(notification.p_item)
                return self.observer.notify(
                    init_on_next_and_complete(
                        item=self.acc,
                        trampoline=notification.p_trampoline,
                        item_scheduler=notification.p_item_scheduler,
                    )
                )

            case OnCompleted():
                if self.acc:
                    return self.observer.notify(
                        init_on_next_and_complete(
                            item=self.acc,
                            trampoline=notification.p_trampoline,
                            item_scheduler=notification.p_item_scheduler,
                        )
                    )
                else:
                    return self.observer.notify(notification)

            case OnError():
                return self.observer.notify(notification)


@dataclass(frozen=True)
class ToListFlowable[S: BaseState, A: BaseSubscribeArgs, U, E](SingleChildFlowableNode[S, A, U, list[U], E]):
    child: FlowableNode[S, A, U, E]
    size: int | None

    @override
    def unsafe_subscribe(
        self,
        state: S,
        observer: Observer[list[U], E],
        args: A,
    ) -> tuple[S, SubscriptionResult]:

        if self.size is None:
            n_observer = ToListObserver(
                observer=observer,
                acc=[],
            )

        else:
            n_observer = BatchedObserver(
                observer=observer,
                acc=[], 
                size=self.size,
            )

        return self.child.unsafe_subscribe(
            state=state,
            observer=n_observer,
            args=args,
        )

    """ Implement abstract methods from SingleChildFlowableNode """

    @property
    @override
    def p_child(self) -> FlowableNode[S, A, U, E]:
        return self.child


def init_to_list_flowable[S: BaseState, A: BaseSubscribeArgs, U, E](
    child: FlowableNode[S, A, U, E],
    size: int | None = None,
):
    return ToListFlowable[S, A, U, E](
        child=child,
        size=size,
    )
