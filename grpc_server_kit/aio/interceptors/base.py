"""Streaming-aware base class for async gRPC server interceptors.

The kit's interceptors wrap *whole* RPCs — including response-streaming ones —
so timings, error mapping, and cleanup cover the full stream lifetime, not just
handler creation. Subclasses implement a single async-generator hook,
:meth:`AsyncServerInterceptor.around_call`, which the base class turns into a
context manager around each of the four gRPC call kinds (unary-unary,
unary-stream, stream-unary, stream-stream).
"""

from __future__ import annotations

import abc
import asyncio
import contextlib
import dataclasses
import functools
from typing import TYPE_CHECKING, Any

import grpc

if TYPE_CHECKING:
    import contextvars
    from collections.abc import AsyncIterator, Awaitable, Callable, Collection, Coroutine
    from types import TracebackType

__all__ = ["AsyncServerInterceptor", "RpcCall", "split_method_name"]


@dataclasses.dataclass(frozen=True, slots=True)
class RpcCall:
    """One RPC as seen by an interceptor.

    Attributes:
        method_name: Full RPC name, e.g. ``"/pkg.Service/Method"``.
        request: The request message (unary request) or an async iterator of
            request messages (streaming request).
        context: The gRPC servicer context of this RPC.
        request_streaming: True for stream-unary / stream-stream calls.
        response_streaming: True for unary-stream / stream-stream calls.
    """

    method_name: str
    request: Any
    context: grpc.aio.ServicerContext[Any, Any]
    request_streaming: bool
    response_streaming: bool


def split_method_name(method_name: str) -> tuple[str, str]:
    """Split ``"/pkg.Service/Method"`` into ``("pkg.Service", "Method")``.

    Returns empty strings for parts that cannot be parsed.
    """
    service, _, method = method_name.removeprefix("/").partition("/")
    return service, method


@contextlib.asynccontextmanager
async def _null_around() -> AsyncIterator[None]:
    yield


def _current_context() -> contextvars.Context | None:
    """The context the running task steps in, or None outside a task."""
    task = asyncio.current_task()
    return task.get_context() if task is not None else None


async def _run_in[T](context: contextvars.Context | None, coro: Coroutine[Any, Any, T]) -> T:
    """Await ``coro`` in ``context``, which costs a task only when another context is current."""
    if context is None or context is _current_context():
        return await coro
    return await asyncio.get_running_loop().create_task(coro, context=context)


class _RpcScope:
    """An around context manager that is left in the context it was entered in.

    grpc drops the response generator of a stream whose client went away while the server was
    writing to it. Nothing is raised inside the generator then: the event loop closes it later, in a
    task of its own, and a teardown running there could not reset a context variable (or detach an
    OpenTelemetry context) that the setup had set in the task of the RPC.
    """

    def __init__(self, around: contextlib.AbstractAsyncContextManager[None]) -> None:
        self._around = around
        self._context: contextvars.Context | None = None

    async def __aenter__(self) -> _RpcScope:
        self._context = _current_context()
        await self._around.__aenter__()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> bool | None:
        return await _run_in(self._context, self._leave(exc_type, exc_val, exc_tb))

    async def close(self, stream: Any) -> None:
        """Close a response stream in the context of the RPC, if it can be closed at all."""
        if getattr(stream, "aclose", None) is not None:
            await _run_in(self._context, self._aclose(stream))

    async def _leave(self, *exc_info: Any) -> bool | None:
        return await self._around.__aexit__(*exc_info)

    @staticmethod
    async def _aclose(stream: Any) -> None:
        await stream.aclose()


def _get_factory_and_behavior(
    handler: grpc.RpcMethodHandler,
) -> tuple[Callable[..., grpc.RpcMethodHandler], Callable[..., Any]]:
    """Return the matching ``*_rpc_method_handler`` factory and the handler behavior."""
    if handler.unary_unary:
        return grpc.unary_unary_rpc_method_handler, handler.unary_unary
    if handler.unary_stream:
        return grpc.unary_stream_rpc_method_handler, handler.unary_stream
    if handler.stream_unary:
        return grpc.stream_unary_rpc_method_handler, handler.stream_unary
    if handler.stream_stream:
        return grpc.stream_stream_rpc_method_handler, handler.stream_stream
    raise NotImplementedError("RPC handler implements no known behavior")


class AsyncServerInterceptor(grpc.aio.ServerInterceptor, abc.ABC):
    """Base class for async server interceptors covering all four RPC kinds.

    Subclasses implement :meth:`around_call` — an async generator that yields
    exactly once:

    - code before ``yield`` runs before the RPC handler is invoked;
    - the RPC (including full consumption of a streaming response) happens at
      the ``yield`` point;
    - code after ``yield`` (or in a ``finally`` block) runs after the RPC has
      fully completed.

    An exception raised by the handler — at any point of a streaming response —
    propagates through the ``yield``, so ordinary ``try/except`` around it
    covers the whole call. Note that :meth:`grpc.aio.ServicerContext.abort`
    raises :class:`grpc.aio.AbortError` (not ``grpc.RpcError``); interceptors
    that must not treat an intentional abort as a failure should re-raise it.

    A client that goes away is not an ``Exception``: the ``yield`` raises
    :class:`asyncio.CancelledError`, or :class:`GeneratorExit` when the server
    was writing a response stream at that moment. Both sides of the ``yield``
    run in one :class:`contextvars.Context` either way, so a token taken before
    it can be reset after it.

    Args:
        skip_methods: Full RPC method names (e.g. ``"/grpc.health.v1.Health/Check"``)
            this interceptor must not wrap at all — handlers for these methods
            pass through with zero interception overhead.

    Example::

        class TimingInterceptor(AsyncServerInterceptor):
            async def around_call(self, call: RpcCall) -> AsyncIterator[None]:
                start = time.perf_counter()
                try:
                    yield
                finally:
                    print(call.method_name, time.perf_counter() - start)
    """

    def __init__(self, *, skip_methods: Collection[str] = ()) -> None:
        super().__init__()
        self._skip_methods = frozenset(skip_methods)

    @abc.abstractmethod
    def around_call(self, call: RpcCall) -> AsyncIterator[None]:
        """Wrap one RPC (async generator: setup before ``yield``, teardown after)."""
        ...

    @functools.cached_property
    def _around_factory(self) -> Callable[[RpcCall], contextlib.AbstractAsyncContextManager[None]]:
        # Built once per interceptor instance; asynccontextmanager itself
        # produces a fresh context manager per call.
        return contextlib.asynccontextmanager(self.around_call)

    @functools.cached_property
    def _wrapped_handlers(self) -> dict[str, tuple[grpc.RpcMethodHandler, grpc.RpcMethodHandler]]:
        # Per-method cache of (source handler, wrapped handler). Registered
        # handlers are stable objects, so the identity check on the source
        # handler keeps the cache correct even for dynamic generic handlers.
        return {}

    def around(self, call: RpcCall) -> contextlib.AbstractAsyncContextManager[None]:
        """Return the per-RPC context manager built from :meth:`around_call`.

        Skipped methods get a no-op context manager. Useful for composing
        interceptors manually and for unit tests.
        """
        if call.method_name in self._skip_methods:
            return _null_around()
        return self._around_factory(call)

    async def intercept_service(
        self,
        continuation: Callable[[grpc.HandlerCallDetails], Awaitable[grpc.RpcMethodHandler | None]],
        handler_call_details: grpc.HandlerCallDetails,
    ) -> grpc.RpcMethodHandler | None:
        """Wrap the resolved RPC handler with :meth:`around_call` (grpc plumbing)."""
        handler = await continuation(handler_call_details)
        if handler is None:
            return None

        raw_method = handler_call_details.method
        method_name = raw_method.decode("utf-8", errors="replace") if isinstance(raw_method, bytes) else raw_method

        if method_name in self._skip_methods:
            return handler

        cached = self._wrapped_handlers.get(method_name)
        if cached is not None and cached[0] is handler:
            return cached[1]

        factory, behavior = _get_factory_and_behavior(handler)

        wrapped_behavior: Callable[..., Any]
        if handler.response_streaming:
            wrapped_behavior = self._wrap_streaming_response(behavior, method_name, bool(handler.request_streaming))
        else:
            wrapped_behavior = self._wrap_unary_response(behavior, method_name, bool(handler.request_streaming))

        wrapped = factory(
            wrapped_behavior,
            request_deserializer=handler.request_deserializer,
            response_serializer=handler.response_serializer,
        )
        self._wrapped_handlers[method_name] = (handler, wrapped)
        return wrapped

    def _wrap_unary_response(
        self,
        behavior: Callable[..., Any],
        method_name: str,
        request_streaming: bool,
    ) -> Callable[..., Any]:
        async def invoke(request_or_iterator: Any, context: grpc.aio.ServicerContext[Any, Any]) -> Any:
            call = RpcCall(
                method_name=method_name,
                request=request_or_iterator,
                context=context,
                request_streaming=request_streaming,
                response_streaming=False,
            )
            async with self.around(call):
                response = await behavior(request_or_iterator, context)
            return response

        return invoke

    def _wrap_streaming_response(
        self,
        behavior: Callable[..., Any],
        method_name: str,
        request_streaming: bool,
    ) -> Callable[..., Any]:
        async def invoke(
            request_or_iterator: Any,
            context: grpc.aio.ServicerContext[Any, Any],
        ) -> AsyncIterator[Any]:
            call = RpcCall(
                method_name=method_name,
                request=request_or_iterator,
                context=context,
                request_streaming=request_streaming,
                response_streaming=True,
            )
            async with _RpcScope(self.around(call)) as scope:
                result = behavior(request_or_iterator, context)
                if not hasattr(result, "__aiter__"):
                    # Handlers written against the read/write API are plain
                    # coroutines (returning None); interceptor-wrapped handlers
                    # may also be coroutines resolving to an async generator.
                    result = await result
                if result is not None:
                    try:
                        async for response in result:
                            yield response
                    finally:
                        # Close the inner generator NOW (client gone / early
                        # break included) so servicer finally-blocks and DI
                        # teardown run inside the RPC, not later under the
                        # event loop's async-generator finalizer.
                        await scope.close(result)

        return invoke
