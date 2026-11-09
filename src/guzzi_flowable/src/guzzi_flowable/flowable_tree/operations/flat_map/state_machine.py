from __future__ import annotations

from dataclasses import dataclass, replace

# states
########


@dataclass(frozen=True)
class FlatMapState:
    pass


@dataclass(frozen=True)
class UnexpectedState(FlatMapState):
    msg: str


@dataclass(frozen=True)
class ActiveState(FlatMapState):
    subscription_counter: int

    active_ids: set[int]

    received_ids: tuple[int, ...]

    is_outer_completed: bool


@dataclass(frozen=True)
class RequestState(ActiveState):
    id: int


@dataclass(frozen=True)
class CompletedState(FlatMapState):
    assigned_ids: dict[int, int]
    received_ids: tuple[int, ...]


@dataclass(frozen=True, slots=True)
class CancelledState(CompletedState):
    index: int


# transition
############


def init_transition():
    return ActiveState(
        subscription_counter=0,
        active_ids=set(),
        received_ids=tuple(),
        is_outer_completed=False,
    )


def on_next_transition(state: FlatMapState, id: int) -> FlatMapState:
    match state:
        case ActiveState(
            received_ids=received_ids,
        ):
            n_received_ids = received_ids + (id,)

            return replace(
                state,
                received_ids=n_received_ids,
                is_outer_completed=state.is_outer_completed,
            )

        case CompletedState(
            assigned_ids=assigned_ids,
            received_ids=received_ids,
        ):
            n_assigned_ids = {
                iter_id: idx for idx, iter_id in assigned_ids.items() if iter_id != id
            }

            return CancelledState(
                assigned_ids=n_assigned_ids,
                received_ids=received_ids,
                index=assigned_ids[id],
            )

        case UnexpectedState():
            return state

        case _:
            return UnexpectedState(f"Unexpected state {state}")


def on_next_and_completed_transition(state: FlatMapState, id: int):
    match state:
        case ActiveState(
            active_ids=active_ids,
            received_ids=received_ids,
            is_outer_completed=is_outer_completed,
        ):
            n_received_ids = received_ids + (id,)
            n_active_ids = active_ids - {id}

            # remaining active Flowables
            if len(n_active_ids) == 0 and is_outer_completed:
                return CompletedState(
                    assigned_ids={},
                    received_ids=n_received_ids,
                )

            else:
                return replace(
                    state,
                    received_ids=n_received_ids,
                    is_outer_completed=is_outer_completed,
                )

        case CompletedState(
            assigned_ids=assigned_ids,
            received_ids=received_ids,
        ):
            n_assigned_ids = {
                iter_id: idx for idx, iter_id in assigned_ids.items() if iter_id != id
            }

            return CancelledState(
                assigned_ids=n_assigned_ids,
                received_ids=received_ids,
                index=assigned_ids[id],
            )

        case UnexpectedState():
            return state

        case _:
            return UnexpectedState(f"Unexpected state {state}")


def on_completed_transition(state: FlatMapState, id: int):
    match state:
        case ActiveState(
            active_ids=active_ids,
            received_ids=received_ids,
            is_outer_completed=is_outer_completed,
        ):
            n_active_ids = active_ids - {id}

            if len(n_active_ids) == 0 and is_outer_completed:
                return CompletedState(
                    assigned_ids={},
                    received_ids=received_ids,
                )

            else:
                return replace(
                    state,
                    active_ids=n_active_ids,
                )

        case CompletedState(
            assigned_ids=assigned_ids,
            received_ids=received_ids,
        ):
            n_assigned_ids = {
                iter_id: idx for idx, iter_id in assigned_ids.items() if iter_id != id
            }

            return CancelledState(
                assigned_ids=n_assigned_ids,
                received_ids=received_ids,
                index=assigned_ids[id],
            )

        case UnexpectedState():
            return state

        case _:
            return UnexpectedState(f"Unexpected state {state}")


def on_error_transition(state: FlatMapState, id: int):
    match state:
        case ActiveState(
            active_ids=active_ids,
            received_ids=received_ids,
        ):
            n_assigned_ids = {
                id: idx
                for idx, id in enumerate(
                    iter_id
                    for iter_id in active_ids
                    if iter_id != id and iter_id not in received_ids
                )
            }

            return CompletedState(
                assigned_ids=n_assigned_ids,
                received_ids=received_ids,
            )

        case CompletedState(
            assigned_ids=assigned_ids,
            received_ids=received_ids,
        ):
            n_assigned_ids = {
                iter_id: idx for idx, iter_id in assigned_ids.items() if iter_id != id
            }

            return CancelledState(
                assigned_ids=n_assigned_ids,
                received_ids=received_ids,
                index=assigned_ids[id],
            )

        case UnexpectedState():
            return state

        case _:
            return UnexpectedState(f"Unexpected state {state}")


def request_transition(state: FlatMapState):
    match state:
        case ActiveState(
            received_ids=received_ids,
        ):
            # there are further notifications
            n_received_ids = received_ids[1:]

            # todo: assert requested_ids is empty
            return RequestState(
                subscription_counter=state.subscription_counter,
                active_ids=state.active_ids,
                received_ids=n_received_ids,
                is_outer_completed=state.is_outer_completed,
                id=received_ids[0],
            )

        case CompletedState(
            assigned_ids=assigned_ids,
            received_ids=received_ids,
        ):
            await_id = received_ids[0]
            n_assigned_ids = {
                iter_id: idx
                for idx, iter_id in assigned_ids.items()
                if iter_id != await_id
            }

            return CancelledState(
                assigned_ids=n_assigned_ids,
                received_ids=received_ids,
                index=assigned_ids[await_id],
            )

        case UnexpectedState():
            return state

        case _:
            return UnexpectedState(f"Unexpected state {state}.")


def cancel_transition(state: FlatMapState):
    match state:
        case ActiveState(
            active_ids=active_ids,
            received_ids=received_ids,
        ):
            n_assigned_ids = {
                iter_id: idx
                for idx, iter_id in enumerate(
                    id for id in active_ids if id not in received_ids
                )
            }

            return CompletedState(
                assigned_ids=n_assigned_ids,
                received_ids=received_ids,
            )

        # Flowable is already completed via on_completed or on_error
        # Certificate provided to the cancel() must be ignored
        case CompletedState():
            return state

        case UnexpectedState():
            return state

        case _:
            return UnexpectedState(f"CancelTransition: Unexpected state {state}.")


def on_next_outer_transition(
    state: FlatMapState,
    is_outer_completed: bool,
) -> ActiveState | UnexpectedState:
    match state:
        case ActiveState(
            subscription_counter=sc,
            active_ids=active_ids,
        ):
            n_sc = sc + 1
            n_active_ids = active_ids | {n_sc}

            return replace(
                state,
                subscription_counter=n_sc,
                active_ids=n_active_ids,
                is_outer_completed=is_outer_completed,
            )

        case UnexpectedState():
            return state

        case _:
            return UnexpectedState(f"OnNextOuter: Unexpected state {state}.")


def on_next_and_complete_outer_transition(
    state: FlatMapState,
) -> ActiveState | UnexpectedState:
    match state:
        case ActiveState(
            subscription_counter=sc,
            active_ids=active_ids,
        ):
            n_sc = sc + 1
            n_active_ids = active_ids | {n_sc}

            return replace(
                state,
                subscription_counter=n_sc,
                active_ids=n_active_ids,
                is_outer_completed=True,
            )

        case UnexpectedState():
            return state

        case _:
            return UnexpectedState(f"OnNextOuter: Unexpected state {state}.")


def on_completed_outer_transition(
    state: FlatMapState,
):
    match state:
        case ActiveState():
            if state.active_ids:
                return replace(
                    state,
                    is_outer_completed=True,
                )

            else:
                return CompletedState(
                    assigned_ids={},
                    received_ids=state.received_ids,
                )

        case UnexpectedState():
            return state

        case _:
            return UnexpectedState(f"OnCompletedOuter: Unexpected state {state}.")
