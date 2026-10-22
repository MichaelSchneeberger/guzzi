from typing import Never


from guzzi_single.single.sources.mutex.acquire_mutex_single import AcquireMutexSingle
from guzzi_single.single.sources.mutex.mutex_single import MutexSingle
from guzzi_single.single_tree.fan_out.mutex.mutex import Mutex
from guzzi_single.single_tree.fan_out.mutex.single_get_value import GetValueSingleNode
from guzzi_single.single_tree.fan_out.mutex.single_set_value import SetValueSingleNode
from guzzi_single.single_tree.base_state import BaseState
from guzzi_single.single_tree.sources.from_value import init_from_value
from guzzi_single.single_tree.base_subscribe_args import BaseSubscribeArgs
from guzzi_single.single.single import (
    Single,
    init_single,
)


class create_mutex[S: BaseState = BaseState, A: BaseSubscribeArgs = BaseSubscribeArgs]:
    def __new__[VU](
        cls,
        initial: VU,
        async_index: int,
    ) -> Single[S, A, Mutex, Never]:
        mutex = Mutex(id=1)
        return MutexSingle(
            child=init_from_value(mutex),
            mutex=mutex,
            initial=initial,
            async_index=async_index,
        )


class acquire[S: BaseState = BaseState, A: BaseSubscribeArgs = BaseSubscribeArgs]:
    def __new__[U](
        cls,
        mutex: Mutex,
    ) -> Single[S, A, U, Never]:
        return AcquireMutexSingle(
            child=GetValueSingleNode(mutex=mutex),
            mutex=mutex,
        )


class set_value[S: BaseState = BaseState, A: BaseSubscribeArgs = BaseSubscribeArgs]:
    def __new__[VU](
        cls,
        mutex: Mutex,
        value: VU,
    ) -> Single[S, A, None, Never]:
        return init_single(
            SetValueSingleNode(
                mutex=mutex,
                value=value,
            )
        )
