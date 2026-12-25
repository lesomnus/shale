package cmd

import (
	"bytes"
	"context"
	"log/slog"
	"testing"

	"github.com/lesomnus/otx/log"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// Who a heartbeat was served as is DEBUG; a refusal on one, and who any
// other call was served as, are logged as they were.
func TestHeartbeatsAreQuiet(t *testing.T) {
	var out bytes.Buffer
	l := slog.New(slog.NewTextHandler(&out, &slog.HandlerOptions{Level: slog.LevelInfo}))
	call := func(method string) string {
		out.Reset()
		_, err := quietHeartbeats(log.Into(context.Background(), l), nil, &grpc.UnaryServerInfo{FullMethod: method},
			func(ctx context.Context, _ any) (any, error) {
				log.From(ctx).InfoContext(ctx, "authenticated")
				log.From(ctx).WarnContext(ctx, "refused")

				return nil, nil
			})
		require.NoError(t, err)

		return out.String()
	}
	v := call("/shale.NodeService/Heartbeat")
	require.NotContains(t, v, "authenticated")
	require.Contains(t, v, "refused")
	require.Contains(t, call("/shale.SetService/List"), "authenticated")
}

func TestNoDatabaseSaysWhereToNameOne(t *testing.T) {
	_, err := Build(context.Background(), Config{})
	require.ErrorContains(t, err, "db.driver")
	require.ErrorContains(t, err, "--dev")
}
