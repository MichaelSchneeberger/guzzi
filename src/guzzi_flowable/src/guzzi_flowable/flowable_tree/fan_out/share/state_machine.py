from __future__ import annotations

from abc import ABC
from dataclasses import dataclass, replace


# States
########


@dataclass(frozen=True)
class BufferMap:
    # Maps each downstream observer to its current item index.
    # The first item received by the share observer starts with index = 0.
    # The index increases with every received item by +1.
    # Note: Incoming notifications are sent to downstream observers included in this mapping.
    mapping: dict[int, int]

    # Represents the item index in the first position of the buffer
    first_index: int

    # Represents the next item index that will be appended to the buffer
    next_index: int

    def copy(
        self,
        mapping: dict[int, int] | None = None,
        first_index: int | None = None,
        next_index: int | None = None,
    ):
        return replace(
            self,
            mapping=mapping if mapping is not None else self.mapping,
            first_index=first_index if first_index is not None else self.first_index,
            next_index=next_index if next_index is not None else self.next_index,
        )


class ShareState(ABC):
    pass


@dataclass(frozen=True)
class UnexpectedState(ShareState):
    msg: str


@dataclass(frozen=True)
class ActiveState(ShareState):
    counter: int

    # Maps each downstream observer to its current location in the buffer
    buffer_map: BufferMap

    # Completed or OnNextAndComplete notification received; complete downstream
    #   observers when reaching the end of the buffer
    is_completed: bool

    def copy(
        self,
        counter: int | None = None,
        buffer_map: BufferMap | None = None,
        is_completed: bool | None = None,
    ):
        return replace(
            self,
            buffer_map=buffer_map if buffer_map is not None else self.buffer_map,
            is_completed=is_completed
            if is_completed is not None
            else self.is_completed,
            counter=counter if counter is not None else self.counter,
        )


@dataclass(frozen=True)
class FirstRequestState(ActiveState):
    pass


@dataclass(frozen=True)
class FromBufferState(ActiveState):
    pass


@dataclass(frozen=True)
class CompletedState(ShareState):
    pass


# State Transitions
###################


def init_transition() -> ActiveState:
    return ActiveState(
        counter=0,
        buffer_map=BufferMap(
            mapping={0: 0},
            first_index=0,
            next_index=0,
        ),
        is_completed=False,
    )


def subscribe_transition(state: ShareState, id: int):
    match state:
        case ActiveState(
            buffer_map=buffer_map,
        ):
            if id in buffer_map.mapping:
                return UnexpectedState("ID already in mapping")

            n_mapping = dict(buffer_map.mapping) | {id: 0}

            n_buffer_map = buffer_map.copy(mapping=n_mapping)

            return state.copy(buffer_map=n_buffer_map)

        case _:
            return UnexpectedState(f"[Subscribe] Unknown State {state}")


def on_next_transition(
    state: ShareState,
) -> ActiveState | CompletedState | UnexpectedState:
    match state:
        case ActiveState(
            buffer_map=buffer_map,
        ):
            return state.copy(
                buffer_map=buffer_map.copy(
                    next_index=buffer_map.next_index + 1,
                ),
            )

        # Observable got cancelled; zero active downstream observers
        case CompletedState():
            return state

        case _:
            return UnexpectedState(f"[OnNext] Unknown State {state}")


def on_next_and_complete_transition(
    state: ShareState,
) -> ActiveState | CompletedState | UnexpectedState:
    match state:
        case ActiveState():
            return state.copy(
                is_completed=True,
            )

        # Observable got cancelled; zero active downstream observers
        case CompletedState():
            return state

        case _:
            return UnexpectedState(f"[OnNextAndComplete] Unknown State {state}")


def on_completed_transition(
    state: ShareState,
) -> ActiveState | CompletedState | UnexpectedState:
    match state:
        case ActiveState():
            return state.copy(is_completed=True)

        # Observable got cancelled; zero active downstream observers
        case CompletedState():
            return state

        case _:
            return UnexpectedState(f"[OnCompleted] Unknown State {state}")


def on_error_transition(
    state: ShareState,
) -> ActiveState | CompletedState | UnexpectedState:
    match state:
        case ActiveState():
            return state.copy(is_completed=True)

        # Observable got cancelled; zero active downstream observers
        case CompletedState():
            return state

        case _:
            return UnexpectedState(f"[OnError] Unknown State {state}")


def request_transition(state: ShareState, id: int) -> ActiveState | UnexpectedState:
    match state:
        case ActiveState(buffer_map=buffer_map):
            n_mapping = buffer_map.mapping.copy()
            index = n_mapping[id]

            # increase index in buffer mapping
            n_mapping[id] = index + 1

            is_first = False
            is_from_buffer = False

            # update first index if necessary
            if index == buffer_map.first_index:
                n_observers = sum(
                    1 for idx in n_mapping.values() if idx == buffer_map.first_index
                )

                # first request
                if n_observers == 0:
                    n_first_index = buffer_map.first_index + 1
                    is_first = True

                else:
                    n_first_index = buffer_map.first_index

            else:
                n_first_index = buffer_map.first_index
                is_from_buffer = True

            n_buffer_map = buffer_map.copy(
                mapping=n_mapping,
                first_index=n_first_index,
            )

            if is_first:
                return FirstRequestState(
                    buffer_map=n_buffer_map,
                    is_completed=state.is_completed,
                )

            if is_from_buffer:
                return FromBufferState(
                    buffer_map=n_buffer_map,
                    is_completed=state.is_completed,
                )

            return state.copy(
                buffer_map=n_buffer_map,
            )

        case _:
            return UnexpectedState(f"[Request] Unknown State {state}")


def cancel_transition(
    state: ShareState, id: int
) -> ActiveState | CompletedState | UnexpectedState:
    match state:
        case ActiveState(buffer_map=buffer_map):
            # if buffer_map is empty, cancel upstream observable
            if len(buffer_map.mapping) == 1:
                return CompletedState()

            n_mapping = buffer_map.mapping.copy()

            # remove downstream observer from buffer_map
            index = n_mapping[id]
            del n_mapping[id]

            if len(n_mapping) == 0:
                return CompletedState()

            else:
                # clean up buffer_map
                if index == buffer_map.first_index:
                    n_first_index = min(idx for idx in n_mapping.values())

                else:
                    n_first_index = buffer_map.first_index

                n_buffer_map = buffer_map.copy(
                    mapping=n_mapping,
                    first_index=n_first_index,
                )

                return state.copy(
                    buffer_map=n_buffer_map,
                )

        case CompletedState():
            # share observable is terminated; don't do anything
            return state

        case _:
            return UnexpectedState(f"[Cancel] Unknown State {state}")
