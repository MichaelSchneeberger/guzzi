from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class FlatMapState:
    pass


@dataclass(frozen=True)
class ErrorState(FlatMapState):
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
class StopContinuationState(CompletedState):
    index: int



# @dataclass(frozen=True, slots=True)
# class TerminatedStateMixin(FlatMapState):
#     """Flowable either completed, errored, or cancelled"""
#
#     # Assign certificate to each active upstream flowable.
#     # This is important as the certificate is either used:
#     # - to stop calling upsream flowable (on_next, on_next_and_complete, ...), or
#     # - to cancel upstream flowable
#     certificates: dict[int, ContCert]
#
#     # None if outer Flowable is already terminated
#     outer_certificate: ContCert | None

