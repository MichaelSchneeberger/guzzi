
from collections.abc import Iterable, Iterator
from typing import Never

from guzzi_do import do
from guzzi_lambdatrace import capture_lambda_trace_error
from guzzi_lambdatrace.typing import LambdaTrace, LambdaTraceError
from guzzi_contcert.typing import ContCert
from guzzi_reactive_primitives.typing import BaseState, BaseSubscribeArgs
from guzzi_single import get_lambda_trace
from guzzi_single.typing import TypedSingle
from guzzi_flowable.flowable_tree.node import FlowableNode
from guzzi_flowable.flowable_tree.sources.create.create import init_create
from guzzi_flowable.flowable_tree.sources.create.operations import CreateSingleSubscribeArgs, init_create_on_completed, init_create_on_error, init_create_on_next, init_create_on_next_and_completed



class from_value[S: BaseState, A: BaseSubscribeArgs]:
    def __new__[U](cls, value: U) -> FlowableNode[S, A, U, Never]:
        source = init_create_on_next_and_completed[S, Never](value)
        return init_create(source)


# type SingleA[U] = CreateSingleSubscribeArgs[U, LambdaTraceError]

class from_iterable[S: BaseState, A: BaseSubscribeArgs]:
    def __new__[U](cls, iterable: Iterable[U]):
        iterator = iter(iterable)

        def start_procedure(lambda_trace: LambdaTrace) -> TypedSingle[S, CreateSingleSubscribeArgs[U, LambdaTraceError], ContCert, LambdaTraceError]:

            try:
                next_item = next(iterator)
                return init_create_on_next[S, LambdaTraceError](next_item).flat_map(
                    lambda _: start_procedure(lambda_trace)
                )

            except StopIteration:
                return init_create_on_completed()

            except Exception as exc:
                error = capture_lambda_trace_error(
                    exception=exc,
                    lambda_trace=lambda_trace,
                )
                return init_create_on_error(error)

        source = get_lambda_trace[S, CreateSingleSubscribeArgs[U, LambdaTraceError]]()
        result = source.flat_map(lambda lambda_trace: start_procedure(lambda_trace))
        return init_create[A](result)

