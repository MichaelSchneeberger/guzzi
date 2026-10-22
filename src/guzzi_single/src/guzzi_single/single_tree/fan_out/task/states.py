from __future__ import annotations

from abc import ABC
from dataclasses import dataclass, replace


# States

class TaskState(ABC):
    pass


@dataclass(frozen=True)
class UnexpectedState(TaskState):
    msg: str


@dataclass(frozen=True)
class NonCancelled(TaskState):
    subscribed: set[int]
    cancelled: set[int]


@dataclass(frozen=True)
class ActiveState(NonCancelled):
    counter: int
    is_outer_cancelled: bool

    def copy(
        self, 
        counter: int | None = None,
        subscribed: set[int] | None = None,
        cancelled: set[int] | None = None,
        is_outer_cancelled: bool | None = None,
    ):
        return replace(
            self,
            counter=counter if counter is not None else self.counter,
            subscribed=subscribed if subscribed is not None else self.subscribed,
            cancelled=cancelled if cancelled is not None else self.cancelled,
            is_outer_cancelled=is_outer_cancelled if is_outer_cancelled is not None else self.is_outer_cancelled,
        )


@dataclass(frozen=True)
class OnSuccessState(NonCancelled):
    pass


@dataclass(frozen=True)
class OnErrorState(NonCancelled):
    pass


@dataclass(frozen=True)
class CancelledState(TaskState): ...


# Transitions

def init_state():
    return ActiveState(
        counter=0,
        subscribed=set(),
        cancelled=set(),
        is_outer_cancelled=False,
    )


def subscribe_transition(
    p_state: TaskState, id: int
) -> ActiveState | OnSuccessState | OnErrorState | CancelledState | UnexpectedState:
    match p_state:
        case ActiveState(subscribed=subscribed):
            n_subscribed = subscribed | {id}

            return p_state.copy(
                subscribed=n_subscribed,
            )

        case OnSuccessState() | OnErrorState() | CancelledState():
            return p_state

        case _:
            return UnexpectedState(f"Unknown State {p_state}")


def on_success_transition(p_state: TaskState) -> OnSuccessState | UnexpectedState:
    match p_state:
        case ActiveState():
            return OnSuccessState(
                cancelled=p_state.cancelled,
                subscribed=p_state.subscribed,
            )

        case _:
            return UnexpectedState(f"Unknown State {p_state}")


def on_error_transition(p_state: TaskState) -> OnErrorState | UnexpectedState:
    match p_state:
        case ActiveState():
            return OnErrorState(
                cancelled=p_state.cancelled,
                subscribed=p_state.subscribed,
            )

        case _:
            return UnexpectedState(f"Unknown State {p_state}")


def cancel_outer_transition(p_state: TaskState) -> TaskState:
    match p_state:
        case ActiveState():
            if len(p_state.subscribed) == 0:
                return CancelledState()

            return p_state.copy(
                is_outer_cancelled=True,
            )

        case _:
            # share observable is terminated; don't do anything
            return p_state


def cancel_transition(p_state: TaskState, id: int) -> TaskState:
    match p_state:
        case ActiveState():
            if id in p_state.subscribed:
                n_subscribed = p_state.subscribed - {id}
                n_cancelled = p_state.cancelled | {id}

                if len(n_subscribed) == 0 and p_state.is_outer_cancelled:
                    return CancelledState()

                return p_state.copy(
                    subscribed=n_subscribed,
                    cancelled=n_cancelled,
                )

            # cancelled before first item is scheduled
            else:
                return CancelledState()

        case _:
            # share observable is terminated; don't do anything
            return p_state
