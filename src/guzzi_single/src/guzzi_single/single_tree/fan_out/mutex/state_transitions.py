from guzzi_single.single_tree.fan_out.mutex.states import (
    ActiveState,
    MutexState,
    IdleState,
    UnexpectedState,
)


def acquire_transition(p_state: MutexState, id: int) -> ActiveState | UnexpectedState:
    match p_state:
        case IdleState():
            return ActiveState(
                current=id,
                aquired=[],
                cancelled=set(),
            )

        case ActiveState():
            n_aquired = p_state.aquired + [id]

            return p_state.copy(aquired=n_aquired)

        case _:
            return UnexpectedState(msg="")


def release_transition(p_state: MutexState, id: int):
    match p_state:
        case ActiveState():
            if p_state.current != id:
                return p_state

            if len(p_state.aquired) == 0:
                return IdleState()

            else:
                n_current, *n_aquired = p_state.aquired

                # n_aquired = p_state.aquired

                return p_state.copy(
                    current=n_current,
                    aquired=n_aquired,
                )

        case IdleState():
            return p_state

        case _:
            return UnexpectedState(msg="")

# def cancel_transition(p_state: MutexState, id: int):
#     match p_state:
#         case ActiveState():
#             if id == p_state.current:
#                 pass
#
#         case _:
#             return UnexpectedState(msg="")
