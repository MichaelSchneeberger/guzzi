from __future__ import annotations

from dataclasses import dataclass

# states
########

class MergeState:
    pass


@dataclass(frozen=True)
class UnexpectedState(MergeState):
    msg: str


@dataclass(frozen=True)
class ActiveState(MergeState):
    active_ids: set[int]

    # Upstream observable IDs (ID is given during subscription)
    #   that emitted an item. Todo: What about completed upstreams?
    received_ids: tuple[int, ...]


@dataclass(frozen=True)
class RequestState(ActiveState):
    id: int


@dataclass(frozen=True)
class CompletedState(MergeState):
    assigned_ids: dict[int, int]
    received_ids: tuple[int, ...]


@dataclass(frozen=True, slots=True)
class StopContinuationState(CompletedState):
    index: int


# transitions
#############


def on_next_transition(state: MergeState, id: int):
    match state:
        case ActiveState(
            active_ids=active_ids,
            received_ids=received_ids,
        ):
            n_received_ids = received_ids + (id,)

            return ActiveState(
                active_ids=active_ids,
                received_ids=n_received_ids,
            )

        case CompletedState(
            assigned_ids=assigned_ids,
            received_ids=received_ids,
        ):
            n_assigned_ids = {
                iter_id: idx for idx, iter_id in assigned_ids.items() if iter_id != id
            }

            return StopContinuationState(
                assigned_ids=n_assigned_ids,
                received_ids=received_ids,
                index=assigned_ids[id],
            )

        case _:
            return UnexpectedState(f"Unexpected state {state}")


def on_next_and_completed(state: MergeState, id: int):
    match state:
        case ActiveState(
            active_ids=active_ids,
            received_ids=received_ids,
        ):
            n_received_ids = received_ids + (id,)
            n_active_ids = active_ids - {id}

            # remaining active Flowables
            if n_active_ids:
                return ActiveState(
                    active_ids=n_active_ids,
                    received_ids=n_received_ids,
                )

            else:
                return CompletedState(
                    assigned_ids={},
                    received_ids=n_received_ids,
                )

        case CompletedState(
            assigned_ids=assigned_ids,
            received_ids=received_ids,
        ):
            n_assigned_ids = {
                iter_id: idx for idx, iter_id in assigned_ids.items() if iter_id != id
            }

            return StopContinuationState(
                assigned_ids=n_assigned_ids,
                received_ids=received_ids,
                index=assigned_ids[id],
            )

        case _:
            return UnexpectedState(f"Unexpected state {state}")


def on_completed_transition(state: MergeState, id: int):
    match state:
        case ActiveState(
            active_ids=active_ids,
            received_ids=received_ids,
        ):
            n_active_ids = active_ids - {id}

            if n_active_ids:
                return ActiveState(
                    active_ids=n_active_ids,
                    received_ids=received_ids,
                )

            else:
                return CompletedState(
                    assigned_ids={},
                    received_ids=received_ids,
                )

        case CompletedState(
            assigned_ids=assigned_ids,
            received_ids=received_ids,
        ):
            n_assigned_ids = {
                iter_id: idx for idx, iter_id in assigned_ids.items() if iter_id != id
            }

            return StopContinuationState(
                assigned_ids=n_assigned_ids,
                received_ids=received_ids,
                index=assigned_ids[id],
            )

        case _:
            return UnexpectedState(f"Unexpected state {state}")


def on_error_transition(state: MergeState, id: int):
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

            return StopContinuationState(
                assigned_ids=n_assigned_ids,
                received_ids=received_ids,
                index=assigned_ids[id],
            )

        case _:
            return UnexpectedState(f"Unexpected state {state}")


def request_transition(state: MergeState):
    match state:
        case ActiveState(
            received_ids=received_ids,
            active_ids=active_ids,
        ):
            n_received_ids = received_ids[1:]

            # todo: assert requested_ids is empty
            return ActiveState(
                received_ids=n_received_ids,
                active_ids=active_ids,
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

            return StopContinuationState(
                assigned_ids=n_assigned_ids,
                received_ids=received_ids,
                index=assigned_ids[await_id],
            )

        case _:
            return UnexpectedState(f"Unexpected state {state}.")


def cancel_transition(state: MergeState):
    match state:
        case ActiveState(
            active_ids=active_ids,
            received_ids=received_ids,
        ):
            n_assigned_ids = {
                id: idx
                for idx, id in enumerate(
                    iter_id for iter_id in active_ids if iter_id not in received_ids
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

        case _:
            return UnexpectedState(f"Unexpected state {state}.")
