package hostagent

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lesomnus/shale/api"
)

// TestMoved: the interfaces go with a heartbeat when the CP has not been
// told them, and not with every one.
func TestMoved(t *testing.T) {
	now := time.Now()
	addr := "10.1.2.80/24"
	a := &Agent{
		Now: func() time.Time { return now },
		Network: func() []*api.HostInterface {
			return []*api.HostInterface{api.HostInterface_builder{Name: "eth0", Addresses: []string{addr}}.Build()}
		},
	}
	says := func(want bool, why string) {
		t.Helper()
		ifs, told := a.Moved()
		require.Equal(t, want, len(ifs) > 0, why)
		told()
	}

	ifs, _ := a.Moved()
	require.NotEmpty(t, ifs, "the first heartbeat")
	says(true, "that one was not answered")
	says(false, "nothing has changed")
	addr = "10.1.2.81/24"
	says(true, "another address")
	says(false, "said")
	a.network.joined()
	says(true, "it joined again")
	now = now.Add(ReportEvery)
	says(true, "a CP that did not know the field learns it")
	says(false, "said")
}
