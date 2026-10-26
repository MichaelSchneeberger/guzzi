from collections.abc import Coroutine
from logging import Logger
from typing import Generator, cast

from guzzi_reactive_primitives.typing import BaseState, BaseSubscribeArgs

from guzzi_lambdatrace import init_empty_lambda_trace
from guzzi_single.single.single import Single, TypedSingle
# from guzzi_reactive_primitives.base_subscribe_args import BaseSubscribeArgs
from guzzi_single.single_tree.operations.flat_map import init_flat_map
from guzzi_single.single_tree.run import run
# from guzzi_single.typing import BaseState


# def convert_async[U, E](
#     coro: Coroutine[TypedSingle[U, E], None, None],
# ) -> TypedSingle[U, E]:
#     """Event loop/runner that executes a coroutine containing StateMonad computations."""
#
#     iterator = cast(
#         Generator[TypedSingle[U, E], None, None],
#         coro.__await__(),
#     )
#
#     monad = iterator.send(None)
#
#     def fn(val_to_send):
#         try:
#             # print(iterator)
#             monad = iterator.send(val_to_send)
#
#         except StopIteration as exc:
#             # The coroutine hit a 'return' statement
#             final_monad = exc.value
#             return final_monad
#
#         # @wraps(monad.flat_map)(coro)
#         return monad.flat_map(fn)
#
#     return monad.flat_map(fn)



def run_async[S: BaseState, A: BaseSubscribeArgs, U, E](
    coro: Coroutine[None, None, Single[S, A, U, E]],
    async_index: int | None = None,
    error_logger: Logger | None = None,
) -> U | E:
    # iterator = coro.__await__()
    iterator = cast(
        Generator[Single[S, A, U, E], None, None],
        coro.__await__(),
    )

    monad = iterator.send(None)

    def fn(val_to_send: U) -> Single[S, A, U, E]:
        try:
            # print(iterator)
            monad = iterator.send(val_to_send)

        except StopIteration as exc:
            # The coroutine hit a 'return' statement
            final_monad = cast(
                Single[S, A, U, E],
                exc.value,
            )

            return final_monad

        # @wraps(monad.flat_map)(coro)
        return monad.flat_map(fn)

    source = monad.flat_map(fn, index=2)

    # child = init_flat_map(
    #     child=monad.child, 
    #     func=fn, 
    #     index=1,
    # )
    #
    # source = monad.copy(
    #     child=child,
    # )

    return run(
        source=source,
        async_index=async_index,
        error_logger=error_logger,
        lambda_stack = init_empty_lambda_trace(),
    )
