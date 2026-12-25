package cmd

import (
	"context"
	"log/slog"
	"strings"

	"github.com/lesomnus/otx/log"
	"google.golang.org/grpc"
)

// Every host of a deployment calls Heartbeat every few seconds, and payday
// logs who each call was served as at INFO: a line that said the same host
// was still itself, thousands of times an hour, was most of the log. On a
// heartbeat it is DEBUG. A heartbeat that is refused is logged as before,
// and so is who was let in on every other call.
//
// It stands before the interceptor that authenticates, which logs through
// the context it is given.
func quietHeartbeats(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	if strings.HasSuffix(info.FullMethod, "/Heartbeat") {
		ctx = log.Into(ctx, slog.New(authenticatedAtDebug{log.From(ctx).Handler()}))
	}

	return next(ctx, req)
}

// authenticatedAtDebug is a handler that takes payday's record of who a
// call was served as (`auth.InterceptorUnary`) down to DEBUG.
type authenticatedAtDebug struct{ slog.Handler }

func (h authenticatedAtDebug) Handle(ctx context.Context, r slog.Record) error {
	if r.Level == slog.LevelInfo && r.Message == "authenticated" {
		r.Level = slog.LevelDebug
		if !h.Enabled(ctx, r.Level) {
			return nil
		}
	}

	return h.Handler.Handle(ctx, r)
}

func (h authenticatedAtDebug) WithAttrs(vs []slog.Attr) slog.Handler {
	return authenticatedAtDebug{h.Handler.WithAttrs(vs)}
}

func (h authenticatedAtDebug) WithGroup(name string) slog.Handler {
	return authenticatedAtDebug{h.Handler.WithGroup(name)}
}
