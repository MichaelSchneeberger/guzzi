from guzzi_single.single_tree.fan_out.task.states import (
    ActiveState,
    CancelledState,
    OnErrorState,
    OnSuccessState,
    UnexpectedState,
    TaskState,
)


def init_state():
    return ActiveState(
        counter=0,
        subscribed=set(),
        cancelled=set(),
        is_outer_cancelled=False,
    )


# def register_downstream_transition(
#     p_state: TaskState,
# ) -> ActiveState | OnSuccessState | OnErrorState | CancelledState | UnexpectedState:
#     match p_state:
#         case ActiveState(
#             counter=counter,
#         ):
#             n_counter = counter + 1
#
#             return p_state.copy(
#                 counter=n_counter,
#             )
#
#         case OnSuccessState() | OnErrorState() | CancelledState():
#             return p_state
#
#         case _:
#             return UnexpectedState(f"Unknown State {p_state}")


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
