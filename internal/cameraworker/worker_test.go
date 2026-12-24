package cameraworker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"testing"
	"time"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/provision"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestExecutorErrorLogsNeverContainCameraSecrets(t *testing.T) {
	const secret = "worker-password:/@ value"
	rawURL := "rtsp://operator:" + secret + "@camera.example/stream"
	escapedURL := "rtsp://operator:" + url.QueryEscape(secret) + "@camera.example/stream"
	for _, makeError := range []struct {
		name  string
		error func(string) error
	}{
		{"driver", func(message string) error { return fmt.Errorf("camera probe failed: %s", message) }},
		{"grpc_status", func(message string) error { return status.Error(codes.Unauthenticated, message) }},
		{"wrapped_context", func(message string) error { return fmt.Errorf("%s: %w", message, context.DeadlineExceeded) }},
	} {
		t.Run(makeError.name, func(t *testing.T) {
			var logs bytes.Buffer
			injected := makeError.error(rawURL + " " + escapedURL)
			w := &Worker{cfg: Config{LeaseSeconds: 30, RetryInterval: time.Second, Log: slog.New(slog.NewJSONHandler(&logs, nil))}}
			e, life := executionFixture(t)
			e.jobs = jobClient{report: func(_ context.Context, r *api.CameraJobReportRequest) (*api.CameraJob, error) {
				require.NotContains(t, r.String(), secret)
				require.Equal(t, provision.Code(injected), r.GetObserved().GetCode())
				return api.CameraJob_builder{Retry: api.CameraJobRetry_builder{Failures: 1, Code: r.GetObserved().GetCode()}.Build()}.Build(), nil
			}}
			// A job's own failure is recorded and never ends the session, even
			// when a driver wraps it in a gRPC status.
			require.Equal(t, outcome{kind: jobDeferred}, w.settle(life, e, injected))
			require.NotContains(t, logs.String(), "connection")
			w.logSessionFailure(injected)
			output := logs.String()
			require.Contains(t, output, "camera job failed")
			require.Contains(t, output, "camera worker connection stopped")
			for _, sensitive := range []string{secret, url.QueryEscape(secret), rawURL, escapedURL, "operator", "camera.example", "camera probe failed"} {
				require.NotContains(t, output, sensitive)
			}
			if errors.Is(injected, context.DeadlineExceeded) {
				require.Contains(t, output, `"context":"deadline_exceeded"`)
			} else {
				require.Contains(t, output, `"code":"`+status.Code(injected).String()+`"`)
			}
		})
	}
}
