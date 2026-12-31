# srv-grpc — developer guide

Status: draft. Generated for org-wide developer automation; review before turning this into a PR.

## Purpose

A gRPC server as a pool resource (configurable material) in the omcrgnt ecosystem. The package wraps `grpc.Server` and is assembled from the resource registry via `Config[T].Build()`, wiring dependencies through sdi and automatically attaching metrics, readiness gating, and OpenTelemetry interceptors.

Import the package as `srvgrpc "github.com/omcrgnt/srv-grpc"`.

## Core types

| Entity | Role |
| --- | --- |
| `GRPCRegistrar` | the sole contract for business services: `RegisterGRPC(*grpc.Server)` |
| `Config[T GRPCRegistrar]` | spec with `Label`, `Host`, `Port`; `Build()` opens `net.Listen` immediately and returns `*Server[T]` |
| `(*Server[T]) BuildConfig() (app.Materializer, error)` | returns `app.Materializer` for integration with app pipeline, carrying over the options `New` was called with |
| `New[T](opts...)` | server constructor with options; `WithUnaryServerInterceptors` adds custom interceptors |
| `Server[T]` | resource wrapping the gRPC server with metrics, gate, and interceptors |
| `GRPCMetrics` | singleton resource registered via `unique.MustAddFixed`; implements `MetricsContributor` |

## Usage

Declare the resource in application catalog:

```go
import (
    srvgrpc "github.com/omcrgnt/srv-grpc"
    "google.golang.org/grpc"
)

type MyHandler struct{}

func (h *MyHandler) RegisterGRPC(s *grpc.Server) {
    pb.RegisterMyServiceServer(s, &myServiceImpl{})
}

func customLogger(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
    // log info.FullMethod here
    return handler(ctx, req)
}

type MyServer struct {
    // The catalog field must be a non-nil New(...) call: options carried by
    // New survive BuildConfig -> Config -> Build; a nil field loses them.
    srv *srvgrpc.Server[MyHandler]
}

func NewMyServer() *MyServer {
    return &MyServer{
        srv: srvgrpc.New[MyHandler](
            srvgrpc.WithUnaryServerInterceptors[MyHandler](customLogger),
        ),
    }
}
```

`Build` is called by the pipeline, not by you: `Config[T].Build()` opens the listener and materializes the runtime `*Server[T]` from the spec and the carried-over options.

Configure via ecfg:

```go
type ServerConfig struct {
    srvgrpc.Config[MyHandler]
}
```

Access the server lifecycle:

```go
stop, err := server.Start(ctx) // err is start failure; stop runs on shutdown
if err == nil {
    // GracefulStop, then Stop on stopCtx timeout
    stopErr := stop(stopCtx)
}
healthErr := server.HealthCheck(ctx)
readyErr := server.ProbeReady(ctx)
```

Disable readiness gate for operations endpoints (must be called before `Start`):

```go
server.DisableGate()
```

## Rules

1. Implement `RegisterGRPC(*grpc.Server)` on your handler type; this is the only contract for service registration.
2. Call `DisableGate()` before `Start` if your service needs to bypass readiness gating.
3. Provide custom unary interceptors via `New(WithUnaryServerInterceptors[...](...))`; they run in addition to the metrics and gate interceptors this package always installs, and execute after them in the chain (metrics is the outermost wrapper, gate rejects with `Unavailable` before your interceptor is reached). Among your own interceptors, the first listed runs outermost (grpc.ChainUnaryInterceptor semantics).
4. The catalog field must be a non-nil `New(...)` call; options are lost when the field is nil at `Build` time.
5. Use `HealthCheck` for serve errors and `ProbeReady` for gate status in operational probes.
6. `Start` returns a stop callback that attempts `GracefulStop` then `Stop` on context timeout.

## Integration

- Depends on `app.Materializer` via `(*Server[T]) BuildConfig() (app.Materializer, error)` for the config-to-resource pipeline.
- `Deps()` declares three requirements: handler `T`, `*GRPCMetrics`, and a duck-typed gate `interface{ Ready() bool }`.
- Metrics interceptors are provided by `GRPCMetrics` singleton through `unique.MustAddFixed` in init.
- Pipeline position: `sdi.Resolve` wires handler, metrics, and gate; gate opens after all `runner.Starter` complete.
- No TLS support: listener opens via `net.Listen` in `Build`, always insecure.
