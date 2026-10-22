
from abc import ABC
from dataclasses import dataclass
from guzzi_single.single_tree.base_subscribe_args import BaseSubscribeArgs, BaseSubscribeArgsImpl
from guzzi_single.single_tree.fan_out.mutex.subscribe_args import MutexSubscribeArgs, MutexSubscribeArgsImpl
from guzzi_single.single_tree.fan_out.task.subscribe_args import TaskSubscribeArgs, TaskSubscribeArgsImpl
from guzzi_single.single_tree.operations.arg_counter import ArgCounterSubscribeArgs, ArgCounterSubscribeArgsImpl


class SubscribeArgs(
    ArgCounterSubscribeArgs,
    MutexSubscribeArgs,
    TaskSubscribeArgs,
    BaseSubscribeArgs,
    ABC,
):
    pass


@dataclass(frozen=True)
class SubscribeArgsImpl(
    ArgCounterSubscribeArgsImpl,
    MutexSubscribeArgsImpl,
    TaskSubscribeArgsImpl,
    BaseSubscribeArgsImpl,
    SubscribeArgs,
):
    pass
