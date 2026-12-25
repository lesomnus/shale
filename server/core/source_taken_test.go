package core

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/lesomnus/shale/api"
)

// An alias is the tenant's, so the source that has it may be in a set the
// caller did not name: the answer says which.
func TestASourceThatIsThereSaysWhichSetHasIt(t *testing.T) {
	f := newCapFixture(t)
	other, err := f.sink.Set().Add(t.Context(), api.SetAddRequest_builder{Tenant: f.tenant, Alias: "other"}.Build())
	require.NoError(t, err)

	_, err = f.core.Source().Add(f.ctx, api.SourceAddRequest_builder{
		Tenant: f.tenant, Set: api.SetRef_builder{Id: other.GetId()}.Build(), Alias: "door",
	}.Build())
	require.Equal(t, codes.AlreadyExists, status.Code(err), err)
	require.Equal(t, `Source already exists: "door" is in set "cams"`, status.Convert(err).Message())
}
