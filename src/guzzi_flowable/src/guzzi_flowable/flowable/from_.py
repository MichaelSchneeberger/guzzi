from typing import Iterable, Never

from guzzi_contcert.typing import ContCert

from guzzi_flowable.flowable.flowable import Flowable, init_flowable
from guzzi_flowable.flowable_tree.fan_in.merge.flowable import init_merge_flowable_node
from guzzi_flowable.flowable_tree.fan_in.zip.flowable import init_zip_flowable_node
from guzzi_flowable.flowable_tree.node import FlowableNode
from guzzi_flowable.flowable_tree.sources.create.create import init_create
from guzzi_flowable.flowable_tree.sources.create.operations import CreateSingleSubscribeArgs
from guzzi_flowable.flowable_tree.state import State
from guzzi_flowable.flowable_tree.subscribe_args import SubscribeArgs
from guzzi_flowable.flowable_tree.from_ import (
    from_value as _from_value,
    from_iterable as _from_iterable,
)
from guzzi_single.single.single import Single


def create[S: State, A: SubscribeArgs, U, E](
    source: Single[S, CreateSingleSubscribeArgs[U, E], ContCert, Never],
) -> Flowable[S, A, U, E]:
    return init_flowable(init_create(source=source))


class from_value[S: State, A: SubscribeArgs]:
    def __new__[U](cls, value: U) -> Flowable[S, A, U, Never]:
        return init_flowable(_from_value(value))


class from_iterable[S: State, A: SubscribeArgs]:
    def __new__[U](cls, iterable: Iterable[U]):
        return init_flowable(_from_iterable[S, A](iterable))

# def from_value[S: State, A: SubscribeArgs, U, E](
#     value: U,
# ) -> Flowable[S, A, U, E]:
#     return init_flowable(_from_value(value))


def merge[S: State, A: SubscribeArgs, U, E](
    observables: tuple[FlowableNode[S, A, U, E], ...],
):
    return init_flowable(child=init_merge_flowable_node(children=observables))


def zip[S: State, A: SubscribeArgs, U, E](
    observables: tuple[FlowableNode[S, A, U, E], ...],
):
    return init_flowable(child=init_zip_flowable_node(children=observables))
