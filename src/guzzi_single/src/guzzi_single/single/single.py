
from __future__ import annotations

from collections.abc import Generator
from dataclasses import dataclass, replace
from typing import Callable, override

from guzzi_lambdatrace import init_empty_lambda_stack
from guzzi_lambdatrace.typing import LambdaStackSummary
from guzzi_contcert.typing import ContCert

from guzzi_single.single_tree.observer import Observer
from guzzi_single.single_tree.operators.flat_map import init_flat_map
from guzzi_single.single_tree.node import SingleNode, SingleChildSingleNode
from guzzi_single.single_tree.state import State
from guzzi_single.single_tree.subscribe_args import SubscribeArgs


@dataclass(frozen=True)
class Single[S: State, A: SubscribeArgs, U, E](SingleChildSingleNode[S, A, U, U, E, E]):
    child: SingleNode[S, A, U, E]

    # used for the donotation.do notation
    def __iter__(self) -> Generator[None, None, U]: ...

    def copy[V, E1](self, child: SingleNode[S, A, V, E1]) -> Single[S, A, V, E1]:
        return replace(self, child=child)

    """ Implement abstract methods from RxSingleNode """

    @override
    def subscribe(
        self,
        state: S,
        observer: Observer[U, E],
        args: A,
    ) -> tuple[S, ContCert]:
        return self.p_child.subscribe(state=state, observer=observer, args=args)

    # @override
    # def traverse(self, state: S) -> tuple[S, int]:
    #     return self.p_child.discover(state)

    """ Operations """

    def flat_map[V, E1](
        self,
        func: Callable[[U], Single[S, A, V, E1]],
        stack: LambdaStackSummary | None = None,
    ):

        def translation(value: U, _: LambdaStackSummary):
            return func(value)

        if stack is None:
            stack = init_empty_lambda_stack()

        child = init_flat_map(
            child=self.child, 
            func=func, 
            index=1,
            # stack=stack,
        )

        return self.copy(
            child=child,
        )

    # def flat_map_with_stack[V, E1](
    #     self,
    #     func: Callable[[U, LambdaStackSummary], Single[S, A, V, E1]],
    #     stack: LambdaStackSummary | None = None,
    # ):
    #
    #     if stack is None:
    #         stack = init_empty_lambda_stack()
    #
    #     child = init_flat_map(
    #         child=self.child, 
    #         func=func, 
    #         # stack=stack,
    #     )
    #
    #     return self.copy(
    #         child=child,
    #     )

    """ Implement abstract methods from SingleChildRxSingleNode """

    @property
    @override
    def p_child(self) -> SingleNode[S, A, U, E]:
        return self.child


def init_single[S: State, A: SubscribeArgs, U, E](
    child: SingleNode[S, A, U, E],
) -> Single[S, A, U, E]:
    return Single(
        child=child,
    )

