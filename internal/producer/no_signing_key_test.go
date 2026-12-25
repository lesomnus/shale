package producer

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/lesomnus/shale/internal/token"
)

// A CP without a signing key is mended by its operator: the segment waits,
// where another refused precondition is the segment's own.
func TestNoSigningKeyIsNotPermanent(t *testing.T) {
	require.False(t, permanent(token.NoSigningKey()))
	require.True(t, permanent(status.Error(codes.FailedPrecondition, "too far ahead")))
}
