from __future__ import annotations
from abc import ABC, abstractmethod

from guzzi_contcert.error_trace import ErrorTrace, StackSummary


class ContCert(ABC):
    @property
    @abstractmethod
    def p_virtual_count(self) -> int: ...

    @property
    @abstractmethod
    def p_async_index(self) -> int: ...

    @property
    @abstractmethod
    def p_is_consumed(self) -> bool: ...

    @abstractmethod
    def consume(
        self,
        virtual_count: int,
        async_index: int,

        # Stack Summary captured when creating the task that consumes ContCert
        # In guzzi_scheduler, init_task captures the stack summary
        stack: StackSummary,
    ) -> None | ErrorTrace: ...

