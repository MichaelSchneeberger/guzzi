from dataclasses import dataclass


@dataclass(frozen=True)
class Mutex:
    id: int
