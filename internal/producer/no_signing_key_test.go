package producer

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/lesomnus/shale/internal/token"
)

// A CP without a signing key is mended by its operator, so the segment waits
// for as long as that takes, where another refused precondition is final once
// it has lasted.
func TestNoSigningKeyIsNeverFinal(t *testing.T) {
	r := refusals{patience: time.Millisecond}
	refused := status.Error(codes.FailedPrecondition, "no ceiling")
	for _, c := range []struct {
		err   error
		final bool
	}{{refused, false}, {refused, true}, {token.NoSigningKey(), false}, {token.NoSigningKey(), false}, {refused, false}} {
		require.Equal(t, c.final, r.final(c.err), "%v", c.err)
		time.Sleep(5 * time.Millisecond)
	}
}
