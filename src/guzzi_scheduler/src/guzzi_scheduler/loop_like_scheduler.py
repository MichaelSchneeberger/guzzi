from abc import ABC

from guzzi_scheduler.instant_scheduler import InstantScheduler


class LoopLikeScheduler(InstantScheduler, ABC):
    """
    A scheduler implementing LoopLikeScheduler ensures that tasks
    are executed in the same order that they are scheduled.
    """
