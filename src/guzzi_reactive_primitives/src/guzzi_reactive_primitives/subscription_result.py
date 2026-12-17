from dataclasses import dataclass

from guzzi_contcert.typing import ContCert
from guzzi_reactive_primitives.cancellable import Cancellable


@dataclass
class SubscriptionResult:
    cancellable: Cancellable
    certificate: ContCert
    # request_observer: RequestObserver


def init_subscription_result(
    cancellable: Cancellable,
    certificate: ContCert,
    # request_observer: RequestObserver,
):
    return SubscriptionResult(
        cancellable=cancellable,
        certificate=certificate,
        # request_observer=request_observer,
    )
