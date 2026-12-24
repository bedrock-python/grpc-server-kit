"""What a draining server does with open health watches, on a real connection.

grpc waits for every open stream before a graceful stop returns, and a Watch never ends by itself,
so one connected watcher used to cost the whole grace period.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass, field

import grpc
import pytest
from grpc_health.v1 import health, health_pb2, health_pb2_grpc

from grpc_server_kit import GrpcApp, GrpcServerConfig
from grpc_server_kit.aio import create_async_grpc_server, run_async_grpc_server
from grpc_server_kit.aio.health import AsyncDynamicHealthServicer

from .conftest import make_echo_generic_handler

pytestmark = pytest.mark.integration

SERVING = health_pb2.HealthCheckResponse.SERVING
NOT_SERVING = health_pb2.HealthCheckResponse.NOT_SERVING

# Long enough that a drain which waits for it cannot be mistaken for one that does not.
GRACE = 5.0
QUICK = 2.0


@dataclass
class Watcher:
    """A Watch stream read in the background, with everything it delivered."""

    statuses: list[int] = field(default_factory=list)
    code: grpc.StatusCode | None = None

    async def follow(self, channel: grpc.aio.Channel) -> None:
        try:
            async for response in health_pb2_grpc.HealthStub(channel).Watch(health_pb2.HealthCheckRequest()):
                self.statuses.append(response.status)
        except grpc.aio.AioRpcError as error:
            self.code = error.code()

    async def until_first_status(self) -> None:
        async with asyncio.timeout(5):
            while not self.statuses:
                await asyncio.sleep(0.01)


@pytest.fixture
def app() -> GrpcApp:
    """An app with the echo handler, nothing built yet."""
    app = GrpcApp(GrpcServerConfig(host="127.0.0.1", port=0, grace_period=GRACE))
    app.register(lambda raw: raw.add_generic_rpc_handlers((make_echo_generic_handler(),)))
    return app


async def _slow(_request: bytes, _context: grpc.aio.ServicerContext[bytes, bytes]) -> bytes:
    await asyncio.sleep(0.5)
    return b"done"


async def _drain_with_watcher(app: GrpcApp) -> tuple[Watcher, float]:
    """Run the app, connect one watcher, shut down; return what it saw and how long that took."""
    app.build()
    run_task = asyncio.create_task(app.run(setup_signals=False))
    watcher = Watcher()
    async with grpc.aio.insecure_channel(f"127.0.0.1:{app.bound_port}") as channel:
        following = asyncio.create_task(watcher.follow(channel))
        await watcher.until_first_status()

        started = time.monotonic()
        app.request_shutdown()
        await asyncio.wait_for(run_task, timeout=GRACE * 2)
        elapsed = time.monotonic() - started
        await asyncio.wait_for(following, timeout=5)
    return watcher, elapsed


async def test__grpc_app__shutdown_with_an_open_watch__ends_the_watch_and_stops_at_once(app: GrpcApp) -> None:
    # Arrange
    app.enable_health()

    # Act
    watcher, elapsed = await _drain_with_watcher(app)

    # Assert
    assert watcher.statuses == [SERVING, NOT_SERVING]
    assert watcher.code == grpc.StatusCode.UNAVAILABLE
    assert elapsed < QUICK


async def test__grpc_app__shutdown_during_a_slow_health_check__does_not_wait_for_the_check(app: GrpcApp) -> None:
    # Arrange
    class SlowAfterTheFirst:
        calls = 0

        async def check(self) -> bool:
            self.calls += 1
            if self.calls > 1:
                await asyncio.sleep(GRACE)
            return True

    checker = SlowAfterTheFirst()
    servicer = AsyncDynamicHealthServicer(checkers=[checker], check_interval=0.01)
    app.add_servicer(servicer, health_pb2_grpc.add_HealthServicer_to_server)

    # Act
    watcher, elapsed = await _drain_with_watcher(app)

    # Assert
    assert watcher.statuses == [SERVING, NOT_SERVING]
    assert elapsed < QUICK


async def test__grpc_app__shutdown_with_a_call_in_flight__lets_the_call_finish(app: GrpcApp) -> None:
    # Arrange
    app.enable_health()
    handlers = {"Slow": grpc.unary_unary_rpc_method_handler(_slow)}
    app.register(lambda raw: raw.add_generic_rpc_handlers((grpc.method_handlers_generic_handler("t.Slow", handlers),)))
    app.build()
    run_task = asyncio.create_task(app.run(setup_signals=False))
    watcher = Watcher()
    async with grpc.aio.insecure_channel(f"127.0.0.1:{app.bound_port}") as channel:
        following = asyncio.create_task(watcher.follow(channel))
        await watcher.until_first_status()
        call = channel.unary_unary("/t.Slow/Slow")(b"")
        await asyncio.sleep(0.1)

        # Act
        app.request_shutdown()
        response = await call

        # Assert
        assert response == b"done"
        await asyncio.wait_for(run_task, timeout=QUICK)
        await following
    assert watcher.statuses == [SERVING, NOT_SERVING]


async def test__grpc_app__async_context_exit_with_an_open_watch__ends_the_watch(app: GrpcApp) -> None:
    # Arrange
    app.enable_health()
    watcher = Watcher()

    # Act
    async with app:
        channel = grpc.aio.insecure_channel(f"127.0.0.1:{app.bound_port}")
        following = asyncio.create_task(watcher.follow(channel))
        await watcher.until_first_status()
        started = time.monotonic()
    elapsed = time.monotonic() - started
    await following
    await channel.close()

    # Assert
    assert watcher.statuses == [SERVING, NOT_SERVING]
    assert elapsed < QUICK


async def test__run_async_grpc_server__given_the_health_servicer__ends_its_watches() -> None:
    # Arrange
    servicer = AsyncDynamicHealthServicer()
    server = create_async_grpc_server(
        interceptors=[],
        settings=GrpcServerConfig(host="127.0.0.1", port=0),
        register_servicers=lambda raw: health_pb2_grpc.add_HealthServicer_to_server(servicer, raw),
    )
    port = server.add_insecure_port("127.0.0.1:0")
    run_task = asyncio.create_task(
        run_async_grpc_server(server, address="test", grace_period=GRACE, setup_signals=False, servicers=[servicer])
    )
    watcher = Watcher()
    async with grpc.aio.insecure_channel(f"127.0.0.1:{port}") as channel:
        following = asyncio.create_task(watcher.follow(channel))
        await watcher.until_first_status()

        # Act
        started = time.monotonic()
        run_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await run_task
        elapsed = time.monotonic() - started
        await following

    # Assert
    assert watcher.statuses == [SERVING, NOT_SERVING]
    assert elapsed < QUICK


async def test__grpc_app__grpc_own_health_servicer__is_told_about_the_shutdown() -> None:
    # Arrange
    app = GrpcApp(GrpcServerConfig(host="127.0.0.1", port=0, grace_period=0.5))
    app.add_servicer(health.aio.HealthServicer(), health_pb2_grpc.add_HealthServicer_to_server)

    # Act
    watcher, _ = await _drain_with_watcher(app)

    # Assert
    # That servicer keeps its streams open, so the drain still takes the grace period.
    assert watcher.statuses == [SERVING, NOT_SERVING]


class _PlainHealth(health_pb2_grpc.HealthServicer):
    """A servicer of the user's own that knows nothing about a graceful shutdown."""

    async def Check(self, request: object, context: object) -> health_pb2.HealthCheckResponse:  # noqa: N802
        return health_pb2.HealthCheckResponse(status=SERVING)

    async def Watch(  # noqa: N802
        self, request: object, context: object
    ) -> AsyncIterator[health_pb2.HealthCheckResponse]:
        yield health_pb2.HealthCheckResponse(status=SERVING)
        await asyncio.sleep(0.3)


class _FailingHealth(_PlainHealth):
    async def enter_graceful_shutdown(self) -> None:
        raise RuntimeError("hook failed")


@pytest.mark.parametrize("servicer", [_PlainHealth(), _FailingHealth()], ids=["no-hook", "failing-hook"])
async def test__grpc_app__servicer_without_a_working_hook__still_drains(
    app: GrpcApp,
    servicer: health_pb2_grpc.HealthServicer,
) -> None:
    # Arrange
    app.add_servicer(servicer, health_pb2_grpc.add_HealthServicer_to_server)

    # Act
    watcher, elapsed = await _drain_with_watcher(app)

    # Assert
    assert watcher.statuses == [SERVING]
    assert watcher.code is None
    assert elapsed < QUICK
