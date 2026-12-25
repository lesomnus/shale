package core

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/ent/producer"
	"github.com/lesomnus/shale/internal/pki"
)

// fromAddress is a call from an address, as the listener says it.
func fromAddress(addr string) context.Context {
	return peer.NewContext(context.Background(), &peer.Peer{Addr: &net.TCPAddr{IP: net.ParseIP(addr), Port: 40000}})
}

// One address does not fill the console with hosts: past its burst a Join
// is refused and writes nothing, and other addresses join as before.
func TestJoinIsLimitedPerAddress(t *testing.T) {
	core, _, _ := producerAliasFixture(t)
	refused := 0
	for i := range 500 {
		_, err := core.Producer().Join(fromAddress("203.0.113.66"), producerAliasJoin(t, fmt.Sprintf("invented-%d", i), "flood"))
		if err != nil {
			require.Equal(t, codes.ResourceExhausted, status.Code(err), "%v", err)
			refused++
		}
	}
	n, err := core.d.Ent.Producer.Query().Where(producer.DateErasedIsNil()).Count(t.Context())
	require.NoError(t, err)
	require.Equal(t, 500-refused, n)
	require.LessOrEqual(t, n, 100)

	_, err = core.Producer().Join(fromAddress("203.0.113.67"), producerAliasJoin(t, "honest", "honest"))
	require.NoError(t, err)
}

// How many hosts of a kind wait at once is bounded, and how many of them
// one address asked for; a host that waits already, or is adopted, is
// answered whatever the count. IPv6 addresses of one /64 are one.
func TestJoinPendingIsBounded(t *testing.T) {
	f := newCapFixture(t)
	f.core.d.JoinLimits = JoinLimits{Rate: -1, Pending: 4, PerAddress: 2}
	for _, h := range joiners(t, f) {
		t.Run(h.kind, func(t *testing.T) {
			join := func(from string, i int, key *pki.HostKey) (*api.JoinAnswer, error) {
				return h.joinAs(fromAddress(from), fmt.Sprintf("bounded-%s-%d", h.kind, i), key)
			}
			keys := make([]*pki.HostKey, 8)
			for i := range keys {
				var err error
				keys[i], err = pki.NewHostKey()
				require.NoError(t, err)
			}
			full := func(err error) {
				t.Helper()
				require.Equal(t, codes.ResourceExhausted, status.Code(err), "%v", err)
			}
			first, err := join("2001:db8::1", 0, keys[0])
			require.NoError(t, err)
			_, err = join("2001:db8::2", 1, keys[1])
			require.NoError(t, err)
			_, err = join("2001:db8::3", 2, keys[2])
			full(err)
			_, err = join("192.0.2.1", 3, keys[3])
			require.NoError(t, err)
			_, err = join("192.0.2.2", 4, keys[4])
			require.NoError(t, err)
			_, err = join("192.0.2.3", 5, keys[5])
			full(err)

			// One that waits goes on asking, and adopting it makes room.
			_, err = join("2001:db8::1", 0, keys[0])
			require.NoError(t, err)
			require.NoError(t, h.adopt(first.GetId()))
			_, err = join("192.0.2.3", 5, keys[5])
			require.NoError(t, err)
			_, err = join("192.0.2.4", 6, keys[6])
			full(err)
			got, err := join("192.0.2.9", 0, keys[0])
			require.NoError(t, err)
			require.Equal(t, api.HostState_HOST_STATE_ADOPTED, got.GetState())
		})
	}
}

// A host that waits and stopped asking is removed after join_pending_ttl;
// one that asked since, and one adopted, stay.
func TestPendingJoinsExpire(t *testing.T) {
	f := newCapFixture(t)
	jobs := NewJobs(f.core.d)
	for _, h := range joiners(t, f) {
		t.Run(h.kind, func(t *testing.T) {
			join := func(name string) (*api.JoinAnswer, *pki.HostKey) {
				key, err := pki.NewHostKey()
				require.NoError(t, err)
				a, err := h.joinAs(context.Background(), "expiring-"+h.kind+"-"+name, key)
				require.NoError(t, err)
				return a, key
			}
			gone, key := join("gone")
			kept, _ := join("kept")
			require.NoError(t, h.adopt(kept.GetId()))

			// The rows are stamped by the store's own clock.
			jobs.expireJoins(t.Context(), time.Now().Add(DefaultJoinPendingTTL-time.Minute))
			again, err := h.joinAs(context.Background(), "expiring-"+h.kind+"-gone", key)
			require.NoError(t, err)
			require.Equal(t, gone.GetId(), again.GetId(), "not before its time")

			jobs.expireJoins(t.Context(), time.Now().Add(DefaultJoinPendingTTL+time.Minute))
			again, err = h.joinAs(context.Background(), "expiring-"+h.kind+"-gone", key)
			require.NoError(t, err)
			require.NotEqual(t, gone.GetId(), again.GetId(), "removed, and joins again as a new host")
			require.NotEmpty(t, h.kept(kept.GetId()))
		})
	}
}

// A known host that asks with a new key waits for an operator as a new one
// does, and is counted (§31): until it is adopted, or no longer asks.
// Before, only rows nobody had adopted were.
func TestPendingHostsCountsKnownOnes(t *testing.T) {
	f := newCapFixture(t)
	pending := func(kind string) int64 { return f.core.pendingHosts(t.Context(), f.now)[kind] }
	for _, h := range joiners(t, f) {
		t.Run(h.kind, func(t *testing.T) {
			first, err := pki.NewHostKey()
			require.NoError(t, err)
			joined, err := h.join(first)
			require.NoError(t, err)
			require.Equal(t, int64(1), pending(h.kind))
			require.NoError(t, h.adopt(joined.GetId()))
			require.Zero(t, pending(h.kind))

			second, err := pki.NewHostKey()
			require.NoError(t, err)
			_, err = h.join(second)
			require.NoError(t, err)
			require.Equal(t, int64(1), pending(h.kind), "known, with a new key")
			was := f.now
			f.now = f.now.Add(DefaultJoinPendingTTL)
			require.Zero(t, pending(h.kind), "and no longer asking")
			f.now = was
			require.NoError(t, h.adopt(joined.GetId()))
			require.Zero(t, pending(h.kind))
		})
	}
}
