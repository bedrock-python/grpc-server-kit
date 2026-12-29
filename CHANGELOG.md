# Changelog

## [0.3.0](https://github.com/bedrock-python/grpc-server-kit/compare/grpc-server-kit-v0.2.2...grpc-server-kit-v0.3.0) (2026-12-29)


### Features

* support Python 3.15 ([#104](https://github.com/bedrock-python/grpc-server-kit/issues/104)) ([5e96a7d](https://github.com/bedrock-python/grpc-server-kit/commit/5e96a7d2fe44e3f9a1e1f51314f3bbcb5216ca41))

## [0.2.2](https://github.com/bedrock-python/grpc-server-kit/compare/grpc-server-kit-v0.2.1...grpc-server-kit-v0.2.2) (2026-12-24)


### Bug Fixes

* count an error status set with set_code() as an error ([#96](https://github.com/bedrock-python/grpc-server-kit/issues/96)) ([f5ded85](https://github.com/bedrock-python/grpc-server-kit/commit/f5ded85020e5d0b0a58065d53482c0a502722681))
* end health watches when the server starts to drain ([#95](https://github.com/bedrock-python/grpc-server-kit/issues/95)) ([0cfc183](https://github.com/bedrock-python/grpc-server-kit/commit/0cfc183fa4fcce1d6ea38639213a05c04a51a31e))
* tear down a cancelled response stream in the context of its RPC ([#97](https://github.com/bedrock-python/grpc-server-kit/issues/97)) ([2227809](https://github.com/bedrock-python/grpc-server-kit/commit/22278097376fd20fc36131e9eaac677e00613f1d))

## [0.2.1](https://github.com/bedrock-python/grpc-server-kit/compare/grpc-server-kit-v0.2.0...grpc-server-kit-v0.2.1) (2026-10-16)


### Bug Fixes

* map a failed outbound RPC instead of passing its status to the caller ([#50](https://github.com/bedrock-python/grpc-server-kit/issues/50)) ([232b190](https://github.com/bedrock-python/grpc-server-kit/commit/232b19076a083774dc52fbf01f1cc7809de04a98)), closes [#48](https://github.com/bedrock-python/grpc-server-kit/issues/48)

## [0.2.0](https://github.com/bedrock-python/grpc-server-kit/compare/grpc-server-kit-v0.1.1...grpc-server-kit-v0.2.0) (2026-09-14)


### ⚠ BREAKING CHANGES

* `BaseGrpcServerSettings(port=0)` now raises `ValidationError`; pass `allow_ephemeral_port=True` (or `GRPC__ALLOW_EPHEMERAL_PORT=true`) to bind an ephemeral port on purpose.

### Features

* BaseGrpcServerSettings rejects port=0 unless allow_ephemeral_port=True ([4a450e4](https://github.com/bedrock-python/grpc-server-kit/commit/4a450e4dbc7ffe0a7d5fd107e9b2d0e7e2c2d279)), closes [#24](https://github.com/bedrock-python/grpc-server-kit/issues/24)

## [0.1.1](https://github.com/bedrock-python/grpc-server-kit/compare/grpc-server-kit-v0.1.0...grpc-server-kit-v0.1.1) (2026-09-06)


### Bug Fixes

* missing exports, context skip_methods, and compression "none" ([#17](https://github.com/bedrock-python/grpc-server-kit/issues/17)) ([9c70e9d](https://github.com/bedrock-python/grpc-server-kit/commit/9c70e9db467f8fc3c25c2426c98869b22a3ce0aa))

## 0.1.0 (2026-08-11)

Initial release of grpc-server-kit.

### Features

* `GrpcApp` facade — server construction, TLS-aware port binding, signal handling and graceful shutdown behind a single object
* Streaming-aware interceptors — one `around_call` hook covers all four RPC kinds, spanning the full response stream
* Canonical interceptor chain: metrics, request context, request logging, tracing, exception mapping, error reporting
* Exception-to-gRPC-status mapping over the MRO with safe, non-leaking details
* gRPC Health Checking Protocol v1 — `Check`/`Watch`, Postgres and Redis dependency checkers, single-flight TTL cache
* SDK-free observability seams for Prometheus metrics, OpenTelemetry tracing and Sentry error reporting
* Dishka DI providers wiring the canonical interceptor chain and the configured server
* Typed configuration: zero-dependency `GrpcServerConfig` dataclass or pydantic `BaseGrpcServerSettings`
* TLS/mTLS credential loading with private-key permission checks
* Zero-dependency core (`grpcio` only) — every integration is an opt-in extra
