from abc import ABC
from dataclasses import dataclass

from guzzi_reactive_primitives.abc import BaseSubscribeArgs, BaseSubscribeArgsImpl


class SubscribeArgs(
    BaseSubscribeArgs,
    ABC,
):
    pass


@dataclass(frozen=True)
class SubscribeArgsImpl(
    BaseSubscribeArgsImpl,
    SubscribeArgs,
):
    pass

# @dataclass
# class SubscribeArgsImpl(AsyncShareSubscribeArgs, BaseSubscribeArgs):
#     virtual_count: int
#     async_index: int
#     scheduler: Scheduler
#     async_share_observers: dict[HotSubject[Any, Any, Any], AsyncShareObserver[Any, Any]]
#
#     @property
#     def p_virtual_count(self) -> int:
#         return self.virtual_count
#
#     @property
#     def p_async_index(self) -> int: 
#         return self.async_index
#
#     # default scheduler when no explicit scheduler is provided
#     @property
#     def p_scheduler(self) -> Scheduler: 
#         return self.scheduler
#
#     def update_basics[V](
#         self, /,
#         virtual_count: int | None = None,
#         async_index: int | None = None,
#         scheduler: Scheduler | None = None,
#     ) -> Self:
#         def gen_args():
#             if virtual_count is not None:
#                 yield 'virtual_count', virtual_count
#             if async_index is not None:
#                 yield 'async_index', async_index
#             if scheduler is not None:
#                 yield 'scheduler', scheduler
#             # if async_share_observers is not None:
#             #     yield 'async_share_observers', async_share_observers
#
#         args = dict(gen_args())
#         return replace(self, **args)
#
#     @property
#     def p_async_share_observers(
#         self,
#     ) -> dict[HotSubject[Any, Any, Any, Any], AsyncShareObserver[Any, Any]]:  # pyright: ignore[reportExplicitAny]
#         return self.async_share_observers
#
#     def update_async_share_observers(
#         self,
#         observers: dict[
#             HotSubject[Any, Any, Any, Any], AsyncShareObserver[Any, Any]  # pyright: ignore[reportExplicitAny]
#         ],
#     ) -> Self:
#         return replace(self, async_share_observers=observers)



# def init_subscribe_args(
#     virtual_count: int,
#     async_index: int,
#     scheduler: Scheduler,
#     async_share_observers: dict[AsyncShareSubject[Any, Any, Any], AsyncShareObserver[Any, Any]],  # pyright: ignore[reportExplicitAny]
# ) -> SubscribeArgs:
#     return SubscribeArgsImpl(
#         virtual_count=virtual_count,
#         async_index=async_index,
#         scheduler=scheduler,
#         async_share_observers=async_share_observers,
#     )
