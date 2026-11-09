from __future__ import annotations

from abc import ABC
from dataclasses import dataclass

# States
########


class ZipState:
    pass


@dataclass(frozen=True)
class UnexpectedState(ZipState):
    msg: str


@dataclass(frozen=True)
class ActiveState(ZipState, ABC):
    # Upstream observable IDs (ID is given during subscription)
    #   that are expected to emit an item or terminate.
    requested_ids: set[int]

    # Upstream observable IDs that completed
    # A completed upstream observable does not automatically
    #   complete the Zip observable. Instead, the Zip observable
    #   completes when an item is requested (via the zip_func)
    #   from a completed upstream observable.
    completed_ids: set[int]


@dataclass(frozen=True)
class CompletedState(ZipState, ABC):
    # Upon completion of the Zip observable, a Contcert is assigned
    #   to every requested upstream observable.
    assigned_ids: dict[int, int]


@dataclass(frozen=True, slots=True)
class StopContinuationState(CompletedState):
    index: int


# Transitions
#############


def on_next_transition(state: ZipState, id: int):
    match state:
        case ActiveState(
            completed_ids=completed_ids,
            requested_ids=requested_ids,
        ):
            # Remove current upstream from the requested upstream IDs
            n_requested_ids = requested_ids - {id}

            return ActiveState(
                requested_ids=n_requested_ids,
                completed_ids=completed_ids,
            )

        case CompletedState(
            assigned_ids=assigned_ids,
        ):
            n_assigned_ids = {iter_id: idx for iter_id, idx in assigned_ids.items() if iter_id != id}

            return StopContinuationState(
                assigned_ids=n_assigned_ids,
                index=assigned_ids[id],
            )

        case _:
            return UnexpectedState(f"Unexpected state {state}")


def on_next_and_complete_transition(state: ZipState, id: int):
    match state:
        case ActiveState(
            completed_ids=completed_ids,
            requested_ids=requested_ids,
        ):
            # Remove current upstream from the requested upstream IDs
            n_requested_ids = requested_ids - {id}
            n_completed_ids = completed_ids | {id}

            return ActiveState(
                requested_ids=n_requested_ids,
                completed_ids=n_completed_ids,
            )

        case CompletedState(
            assigned_ids=assigned_ids,
        ):
            n_assigned_ids = {iter_id: idx for iter_id, idx in assigned_ids.items() if iter_id != id}

            return StopContinuationState(
                assigned_ids=n_assigned_ids,
                index=assigned_ids[id],
            )

        case _:
            return UnexpectedState(f"Unexpected state {state}")


def on_completed_transition(state: ZipState, id: int):
    match state:
        case ActiveState(
            requested_ids=requested_ids,
        ):
            n_assigned_ids = {
                iter_id: idx for idx, iter_id in enumerate(iter_id for iter_id in requested_ids if iter_id != id)
            }

            return CompletedState(
                assigned_ids=n_assigned_ids,
            )

        case CompletedState(
            assigned_ids=assigned_ids,
        ):
            n_assigned_ids = {iter_id: idx for iter_id, idx in assigned_ids.items() if iter_id != id}

            return StopContinuationState(
                assigned_ids=n_assigned_ids,
                index=assigned_ids[id],
            )

        case _:
            return UnexpectedState(f"Unexpected state {state}")


def on_error_transition(state: ZipState, id: int):
    match state:
        case ActiveState(
            requested_ids=requested_ids,
        ):
            # For zip, if one fails, we probably want to cancel all others
            n_assigned_ids = {
                iter_id: idx for idx, iter_id in enumerate(iter_id for iter_id in requested_ids if iter_id != id)
            }

            return CompletedState(
                assigned_ids=n_assigned_ids,
            )

        case CompletedState(
            assigned_ids=assigned_ids,
        ):
            n_assigned_ids = {iter_id: idx for idx, iter_id in assigned_ids.items() if iter_id != id}

            return StopContinuationState(
                assigned_ids=n_assigned_ids,
                index=assigned_ids[id],
            )

        case _:
            return UnexpectedState(f"Unexpected state {state}")


def request_transition(state: ZipState, requested_ids: set[int]):
    match state:
        case ActiveState(completed_ids=completed_ids):
            # todo: assert requested_ids is empty
            return ActiveState(
                requested_ids=requested_ids,
                completed_ids=completed_ids,
            )

        case CompletedState():
            # todo: assert assigned_ids is empty
            return CompletedState(assigned_ids={})

        case _:
            return UnexpectedState(f"Unexpected state {state}.")


def cancel_transition(state: ZipState):
    match state:
        case ActiveState(
            requested_ids=requested_ids,
        ):
            n_assigned_ids = {iter_id: idx for idx, iter_id in enumerate(requested_ids)}

            return CompletedState(
                assigned_ids=n_assigned_ids,
            )

        # Flowable is already completed via on_completed or on_error
        # Certificate provided to the cancel() must be ignored
        case CompletedState():
            return state

        case _:
            return UnexpectedState(f"Unexpected state {state}.")
