from dataclasses import dataclass, replace


@dataclass
class SyncedContextState:
    count: int

    def increase_count(self):
        return replace(self, count=self.count + 1)
