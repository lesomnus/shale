package cli

import (
	"context"

	"github.com/lesomnus/payday/config"
	// The exporters `otel:` can name (§31): OTLP to a collector, and debug,
	// JSON lines to a file, for a host with no collector to reach (a
	// producer on a soak test reads its own numbers from a tmpfs).
	_ "github.com/lesomnus/mkot/debug"
	_ "github.com/lesomnus/mkot/otlp"

	"github.com/lesomnus/shale/cmd"
)

// Telemetry builds what this app's `otel:` describes and puts it on the
// context, answering with that context and what shuts it down.
//
// It is written here rather than done by payday, and that is the same decision
// `cmd/serve.go` makes about the stack: the order is load-bearing and belongs
// where it can be read. `Build` answers with a **new context**, and everything
// that logs, traces or measures reads the providers off it -- so this has to
// happen before `cmd.Build`, and a reader has to be able to see that it does.
//
// # What it costs to leave out
//
// Silence, and nothing else. `grpcx` puts a request logger and a tracer on
// every server it builds, both read from `otx.From(ctx)`, and `otx.From`
// answers a context carrying nothing with the OpenTelemetry globals -- which
// discard what they are given. The app serves, every call succeeds, and there
// is no log anywhere.
//
// It is worth knowing that this happened: an app shipped with `otel:` in its
// configuration and these three calls missing, and what found it was somebody
// wondering where the request log had gone. `grpcx` says so on stderr now,
// once, which is the only channel left when the log is the broken thing.
//
// # In the sandbox
//
// The same three calls, in `wasm/main.go`, with no configuration to read: the
// defaults give the pretty exporter, and on Wasm that writes to the browser's
// console rather than to a stderr nothing reads. The request logger is named
// there rather than through `grpcx`, since a message port has no
// `grpc.ServerOption`.
func Telemetry(ctx context.Context, c *cmd.Config) (context.Context, func(), error) {
	readable(&c.Otel.Config)
	ctx, o, err := c.Otel.Build(ctx, config.Service{
		Name: cmd.Name,

		// The Go package instruments are created from. Without it an
		// instrument is attributed to whichever library happened to make it,
		// and a dashboard groups by the name of a dependency.
		Scope: "github.com/lesomnus/shale",
	})
	if err != nil {
		return nil, nil, err
	}

	if err := o.Start(ctx); err != nil {
		return nil, nil, err
	}
	if err := registerRuntimeMetrics(ctx); err != nil {
		return nil, nil, err
	}

	// Shutdown and not ForceFlush: shutting the providers down is what flushes
	// the last batch, and a process that exits without it loses whatever that
	// batch held.
	// Bounded, and not on this context as it is: a signal has ended it by then,
	// and an exporter handed it gives up what it holds.
	return ctx, func() { cmd.Stop.Telemetry(ctx, o) }, nil
}
