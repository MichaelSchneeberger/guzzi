
from abc import ABC, abstractmethod
from logging import Logger
from threading import Lock

from guzzi_contcert.typing import ContCert
from guzzi_contcert.to import take


class ContCertProvider(ABC):
    @property
    @abstractmethod
    def p_provider_cert(self) -> ContCert: ...

    @p_provider_cert.setter
    @abstractmethod
    def p_provider_cert(self, val: ContCert): ...

    @property
    @abstractmethod
    def p_provider_lock(self) -> Lock: ...

    @property
    @abstractmethod
    def p_lambda_trace_logger(self) -> Logger: ...

    def provide_cont_cert(
        self,
        cert: ContCert,
    ):
        with self.p_provider_lock:
            self.p_provider_cert = cert

    def acquire_certificate(
        self, 
        virtual_count: int,
    ) -> ContCert:
        """
        Args:
            count (int): The virtual count of the returned contcert.
        """

        with self.p_provider_lock:
            cert, self.p_provider_cert = take(
                cert=self.p_provider_cert,
                virtual_count=virtual_count,
                lambda_trace_logger=self.p_lambda_trace_logger,
            )

        return cert


