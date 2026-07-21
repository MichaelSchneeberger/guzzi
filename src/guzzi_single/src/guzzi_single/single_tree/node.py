from abc import ABC, abstractmethod
from typing import TypeVar, override

from guzzi_contcert.typing import ContCert
from guzzi_scheduler import init_trampoline, init_task
from guzzi_scheduler.typing import LoopLikeScheduler, Trampoline

from guzzi_single.single_tree.observer import Observer
from guzzi_single.single_tree.state import State
from guzzi_single.single_tree.subscribe_args import SubscribeArgs


E = TypeVar("E", contravariant=True)


class SingleNode[S, A, U, E](ABC):
    @abstractmethod
    def subscribe(
        self,
        state: S,
        observer: Observer[U, E],
        args: A,
    ) -> tuple[S, ContCert]: ...

    @abstractmethod
    def discover(self, state: S) -> S: ...

    @abstractmethod
    def assign_virtual_count(
        self,
        state: S,
        virtual_count: int,
        async_index: int,
    ) -> S: ...


class SingleLeave[S: State, A: SubscribeArgs, U, E](SingleNode[S, A, U, E], ABC):
    @abstractmethod
    def _subscribe(
        self,
        state: S,
        observer: Observer[U, E],
        args: A,
        trampoline: Trampoline,
        item_scheduler: LoopLikeScheduler,
    ) -> ContCert: ...

    @override
    def subscribe(
        self,
        state: S,
        observer: Observer[U, E],
        args: A,
    ) -> tuple[S, ContCert]:

        def subscription_callable():
            trampoline = init_trampoline(
                lambda_trace_logger=state.p_lambda_trace_logger
            )

            def trampoline_callable():
                return self._subscribe(
                    state=state,
                    observer=observer,
                    args=args,
                    trampoline=trampoline,
                    item_scheduler=state.p_item_scheduler,
                )

            return trampoline.run(
                task=init_task(
                    callable=trampoline_callable,
                    virtual_count=args.p_virtual_count,
                    async_index=args.p_async_index,
                    cancellation=args.p_cancellation,
                ),
            )

        cert = state.p_item_scheduler.schedule(
            task=init_task(
                callable=subscription_callable,
                virtual_count=args.p_virtual_count,
                async_index=args.p_async_index,
                cancellation=args.p_cancellation,
            ),
        )

        return state, cert

    @override
    def discover(self, state: S) -> S:
        return state

    @override
    def assign_virtual_count(
        self,
        state: S,
        virtual_count: int,
        async_index: int,
    ) -> S:
        return state


class SingleChildSingleNode[S, A, U, V, E0, E1](SingleNode[S, A, V, E1], ABC):
    """
    Represents a continuation monad node with a single child.
    """

    @property
    @abstractmethod
    def p_child(self) -> SingleNode[S, A, U, E0]: ...

    @override
    def discover(self, state: S) -> S:
        return self.p_child.discover(state)

    @override
    def assign_virtual_count(
        self,
        state: S,
        virtual_count: int,
        async_index: int,
    ) -> S:
        return self.p_child.assign_virtual_count(state, virtual_count, async_index)
