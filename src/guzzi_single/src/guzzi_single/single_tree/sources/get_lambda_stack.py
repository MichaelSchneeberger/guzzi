
from dataclasses import dataclass
from typing import Never, override

from guzzi_reactive_primitives.typing import BaseState, BaseSubscribeArgs, ItemScheduler


from guzzi_contcert.typing import ContCert
from guzzi_lambdatrace.typing import LambdaTrace

from guzzi_single.single_tree.notifications import init_on_success
from guzzi_single.single_tree.observer import Observer
from guzzi_single.single_tree.node import SingleLeave


type E = Never


@dataclass(frozen=True)
class GetLambdaTrace[S: BaseState, A: BaseSubscribeArgs](SingleLeave[S, A, LambdaTrace, E]):

    @override
    def __str__(self) -> str:
        return "get_trampoline()"

    """ Implement abstract methods from SingleNode """

    @override
    def _subscribe(
        self,
        state: S,
        observer: Observer[LambdaTrace, E],
        args: A,
        item_scheduler: ItemScheduler,
    ) -> ContCert:
        return observer.notify(
            init_on_success(
                item=args.p_lambda_stack,
                item_scheduler=state.p_item_scheduler,
            )
        )


# class init_get_lambda_trace[S: BaseState, A: BaseSubscribeArgs]() -> GetLambdaTrace[S, A]:
#     return GetLambdaTrace()
init_get_lambda_trace = GetLambdaTrace
