from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from logging import Logger

from guzzi_common import capture_stack_summary
from guzzi_common.typing import ErrorTrace
from guzzi_contcert.typing import ContCert, ContCertLogger
from guzzi_scheduler import init_trampoline
from guzzi_scheduler.task import init_task
from guzzi_scheduler.typing import Cancellation, LoopLikeScheduler, Trampoline


def schedule_item(
    scheduler: LoopLikeScheduler,
    error_logger: Logger,
    contcert_logger: ContCertLogger,
    callable: Callable[[ItemScheduler], ContCert],
    virtual_count: int,
    async_index: int,
    cancellation: Cancellation | None,
) -> ContCert:
    def subscription_callable():
        trampoline = init_trampoline(error_logger=error_logger)

        def trampoline_callable():
            return callable(ItemScheduler(
                error_logger=error_logger,
                scheduler=scheduler,
                trampoline=trampoline,
                contcert_logger=contcert_logger,
            ))

        match trampoline.run(
            task=init_task(
                callable=trampoline_callable,
                virtual_count=virtual_count,
                async_index=async_index,
                cancellation=cancellation,
                stack=stack,
            ),
        ):
            case ContCert() as cert:
                pass

            case ErrorTrace() as err:
                cert = contcert_logger.error(
                    msg=err.format(),
                    virtual_count=virtual_count,
                    async_index=async_index,
                )

        return cert

    stack = capture_stack_summary()

    match scheduler.schedule(
        task=init_task(
            callable=subscription_callable,
            virtual_count=virtual_count,
            async_index=async_index,
            cancellation=cancellation,
            stack=stack,
        ),
    ):
        case ContCert() as cert:
            pass

        case ErrorTrace() as err:
            cert = contcert_logger.error(
                msg=err.format(),
                virtual_count=virtual_count,
                async_index=async_index,
            )
    return cert


@dataclass(frozen=True)
class ItemScheduler:
    scheduler: LoopLikeScheduler
    trampoline: Trampoline
    error_logger: Logger
    contcert_logger: ContCertLogger

    def schedule(
        self,
        callable: Callable[[ItemScheduler], ContCert],
        virtual_count: int,
        async_index: int,
        cancellation: Cancellation | None,
    ) -> ContCert | ErrorTrace:
        return schedule_item(
            scheduler=self.scheduler,
            error_logger=self.error_logger,
            contcert_logger=self.contcert_logger,
            callable=callable,
            virtual_count=virtual_count,
            async_index=async_index,
            cancellation=cancellation,
        )

        # def subscription_callable():
        #     trampoline = init_trampoline(error_logger=self.error_logger)
        #
        #     def trampoline_callable():
        #         return callable(ItemScheduler(
        #             scheduler=self.scheduler,
        #             trampoline=trampoline,
        #             error_logger=self.error_logger,
        #         ))
        #
        #     return trampoline.run(
        #         task=init_task(
        #             callable=trampoline_callable,
        #             virtual_count=virtual_count,
        #             async_index=async_index,
        #             cancellation=cancellation,
        #         ),
        #     )
        #
        # return self.scheduler.schedule(
        #     task=init_task(
        #         callable=subscription_callable,
        #         virtual_count=virtual_count,
        #         async_index=async_index,
        #         cancellation=cancellation,
        #     ),
        # )


def init_item_scheduler(
    scheduler: LoopLikeScheduler,
    trampoline: Trampoline,
    error_logger: Logger,
    contcert_logger: ContCertLogger,
):
    return ItemScheduler(
        scheduler=scheduler,
        trampoline=trampoline,
        error_logger=error_logger,
        contcert_logger=contcert_logger,
    )
