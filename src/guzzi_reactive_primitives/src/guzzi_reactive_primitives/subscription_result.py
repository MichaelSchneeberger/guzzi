from dataclasses import dataclass

from guzzi_contcert.typing import ContCert
from guzzi_reactive_primitives.cancellable import Cancellable


@dataclass
class SubscriptionResult:
    cancellable: Cancellable
    certificate: ContCert


def init_subscription_result(
    cancellable: Cancellable,
    certificate: ContCert,
):
    return SubscriptionResult(
        cancellable=cancellable,
        certificate=certificate,
    )
