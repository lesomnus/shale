package core

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/token"
)

// Without a signing key an allocation is refused by the name of what is
// missing, not as an internal error, and is given again once there is one.
func TestAllocateWithoutASigningKey(t *testing.T) {
	x := require.New(t)
	f := newCapFixture(t)
	keys := f.core.d.Keys
	x.NoError(keys.Ready(f.ctx))
	_, err := f.client.SigningKey.Delete().Exec(f.ctx)
	x.NoError(err)
	x.True(token.IsNoSigningKey(keys.Ready(f.ctx)))

	req := api.SetAllocateRequest_builder{Ref: api.SetRef_builder{Id: f.set.GetId()}.Build()}.Build()
	_, err = f.core.Set().Allocate(f.ctx, req)
	x.Equal(codes.FailedPrecondition, status.Code(err))
	x.True(token.IsNoSigningKey(err), "%v", err)
	x.ErrorContains(err, "shale init")

	_, err = keys.Create(f.ctx, f.sink, true)
	x.NoError(err)
	_, err = f.core.Set().Allocate(f.ctx, req)
	x.NoError(err)
}
