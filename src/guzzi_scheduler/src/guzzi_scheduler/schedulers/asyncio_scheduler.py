import asyncio
from dataclasses import dataclass
import datetime
from logging import Logger
from threading import Lock
from typing import override

from guzzi_contcert import init_atomic_contcert, init_empty_contcert
from guzzi_contcert.contcert import ContCert

from guzzi_scheduler.contcert_provider import ContCertProvider
from guzzi_scheduler.task import Task
from guzzi_scheduler.scheduler import Scheduler


@dataclass
class AsyncIOSchedulerBase(Scheduler):
    lambda_trace_logger: Logger
    loop: asyncio.AbstractEventLoop

    def start(self):
        asyncio.set_event_loop(self.loop)
        self.loop.run_forever()

    @override
    def now(self):
        return datetime.datetime.now()

    @override
    def schedule(
        self,
        task: Task,
    ):
        def callback():
            self._execute_task(
                task=task,
            )

        self.loop.call_soon_threadsafe(callback)

        return init_atomic_contcert(
            virtual_count=task.virtual_count,
            async_index=task.async_index,
        )

    # def schedule_asyncio(
    #     self,
    #     task: Coroutine,
    #     weight: int,
    # ):
    #     async def coro():
    #         certificate = await task
    #
    #         certificate.validate(weight=weight)
    #
    #     asyncio_task = self.loop.create_task(coro())
    #
    #     certificate = self._create_certificate(
    #         weight=weight,
    #         stack=get_frame_summary(),
    #     )
    #
    #     return certificate, asyncio_task

    @override
    def schedule_relative(
        self,
        duetime: float,
        task: Task,
    ):
        def call_later():
            def callback():
                self._execute_task(
                    task=task,
                )

            self.loop.call_later(duetime, callback)

        self.loop.call_soon_threadsafe(call_later)

        return init_atomic_contcert(
            virtual_count=task.virtual_count,
            async_index=task.async_index,
        )

    @override
    def schedule_absolute(
        self,
        duetime: datetime.datetime,
        task: Task,
    ):
        duetime_seconds = (duetime - self.now()).total_seconds()

        return self.schedule_relative(
            duetime=duetime_seconds,
            task=task,
        )

    def stop(
        self,
    ):
        """
        The stop function is capable of creating the finishing Continuation
        """

        def callback():
            self.loop.stop()

        self.loop.call_soon_threadsafe(callback)

    """ Implement abstract methods from InstantScheduler """

    @property
    @override
    def p_lambda_trace_logger(self) -> Logger:
        return self.lambda_trace_logger

    # """ Implement abstract methods from async_indexProvider """
    #
    # @property
    # @override
    # def p_min_async_index_capability(self) -> int:
    #     return 0


@dataclass
class AsyncIOScheduler(AsyncIOSchedulerBase):
    def run(
        self,
        task: Task,
    ) -> ContCert:
        cert = self.schedule(task)

        self.start()

        return cert


def init_async_io_scheduler(
    lambda_trace_logger: Logger,
    loop: asyncio.AbstractEventLoop | None = None,
):
    if loop is None:
        loop = asyncio.new_event_loop()

    return AsyncIOScheduler(
        lambda_trace_logger=lambda_trace_logger,
        loop=loop,
    )


@dataclass
class ContainedAsyncIOScheduler(ContCertProvider, AsyncIOScheduler):
    provider_lock: Lock
    provider_cert: ContCert

    def run(
        self,
        task: Task,
    ) -> ContCert:
        cert = self.schedule(task)

        self.provide_cont_cert(
            cert=cert,
        )

        self.start()

        return self.p_provider_cert

    """ Implement abstract methods from InstantScheduler """

    @property
    @override
    def p_lambda_trace_logger(self) -> Logger:
        return self.lambda_trace_logger

    """ Implement abstract methods from guzzi_contcertProvider """

    @property
    @override
    def p_provider_cert(self) -> ContCert:
        return self.provider_cert

    @p_provider_cert.setter
    def p_provider_cert(self, val: ContCert):
        self.provider_cert = val

    @property
    @override
    def p_provider_lock(self) -> Lock:
        return self.provider_lock


def init_contained_async_io_scheduler(
    lambda_trace_logger: Logger,
    async_index: int,
    loop: asyncio.AbstractEventLoop | None = None,
):
    if loop is None:
        loop = asyncio.new_event_loop()

    return ContainedAsyncIOScheduler(
        lambda_trace_logger=lambda_trace_logger,
        loop=loop,
        provider_lock=Lock(),
        provider_cert=init_empty_contcert(async_index=async_index),
    )
