from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, override

from guzzi_reactive_primitives.abc import LeaveNode
from guzzi_lambdatrace import capture_lambda_trace_error
from guzzi_lambdatrace.typing import LambdaTraceError

from guzzi_single.single_tree.base_state import BaseState
from guzzi_single.single_tree.base_subscribe_args import BaseSubscribeArgs
from guzzi_single.single_tree.node import SingleNode
from guzzi_single.single_tree.observer import Observer
from guzzi_single.single_tree.sources.from_error import init_from_error
from guzzi_single.single_tree.subscription_result import SubscriptionResult


@dataclass(frozen=True)
class CreateSingleNode[S: BaseState, A: BaseSubscribeArgs, U, E](
    SingleNode[S, A, U, E | LambdaTraceError],
    LeaveNode[S, A],
):
    func: Callable[[], SingleNode[S, A, U, E]]

    @override
    def subscribe(
        self,
        state: S,
        observer: Observer[U, E | LambdaTraceError],
        args: A,
    ) -> tuple[S, SubscriptionResult]:
        try:
            node = self.func()
        except Exception as exception:
            error = capture_lambda_trace_error(
                exception=exception,
                lambda_trace=args.p_lambda_stack,
            )
            node = init_from_error[S, A, U](error)

        return node.subscribe(state, observer, args)

