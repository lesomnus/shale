package core

import (
	"context"
	"net/netip"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/lesomnus/payday/grpcx"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/ent/cameraworker"
	"github.com/lesomnus/shale/internal/ent/node"
	"github.com/lesomnus/shale/internal/ent/producer"
	"github.com/lesomnus/shale/internal/ent/reader"
	"github.com/lesomnus/shale/internal/ent/relay"
	"github.com/lesomnus/shale/internal/ent/satellite"
)

// What bounds Join (§33.4), which asks for no credential and writes a row:
// how often one address calls it, how many hosts may wait at once, and how
// long one that stopped asking is kept.

// JoinLimits are those bounds; a zero is the default of §36.1.
type JoinLimits struct {
	// Rate and Burst are the Joins one source address may make, a second
	// and at once. A negative Rate is no limit.
	Rate  float64
	Burst int
	// Pending is how many hosts of one kind may wait for adoption at once,
	// and PerAddress how many of them may have joined from one source
	// address, so that one address does not use up what is everybody's.
	Pending    int
	PerAddress int
	// TTL is how long a host that waits and no longer asks is kept.
	TTL time.Duration
}

func (l JoinLimits) filled() JoinLimits {
	if l.Rate == 0 {
		l.Rate = DefaultJoinRate
		if l.Burst == 0 {
			l.Burst = DefaultJoinBurst
		}
	}
	if l.Burst <= 0 {
		l.Burst = max(1, int(l.Rate))
	}
	if l.Pending <= 0 {
		l.Pending = DefaultJoinPendingMax
	}
	if l.PerAddress <= 0 {
		l.PerAddress = DefaultJoinPendingPerAddress
	}
	if l.TTL <= 0 {
		l.TTL = DefaultJoinPendingTTL
	}

	return l
}

// joins is what one process keeps of them. The rate is counted by each CP
// process on its own, as the other limits are (§35.1); the rows are the
// database's.
type joins struct {
	once    sync.Once
	limiter grpcx.Limiter
	// making is held from counting the hosts that wait to adding one, so
	// that joins at once do not all find the last place free.
	making sync.Mutex
}

// joinFrom is the source address of a Join, which every kind of host's
// begins with: it is refused here, before anything of it is read, when its
// address has joined too often. The address is the connection's, or the one
// a trusted proxy named (§34.10); there is none in a process that calls
// itself, which is not limited.
func (s Core) joinFrom(ctx context.Context) (string, error) {
	from, ok := peerAddr(ctx)
	if !ok || from == "" {
		return from, nil
	}
	l := s.d.JoinLimits.filled()
	if l.Rate < 0 {
		return from, nil
	}
	s.d.joins.once.Do(func() { s.d.joins.limiter = grpcx.NewLimiter(l.Rate, l.Burst) })
	if wait, ok := s.d.joins.limiter.Allow(ctx, joinSource(from), 1); !ok {
		return "", status.Errorf(codes.ResourceExhausted, "too many joins from %s; ask again in %s", from, wait.Round(100*time.Millisecond))
	}

	return from, nil
}

// joinSource is what counts as one address: an IPv6 one by its /64, which
// is what one machine is given to choose from.
func joinSource(from string) string {
	ip, err := netip.ParseAddr(from)
	if err != nil {
		return from
	}
	ip = ip.Unmap().WithZone("")
	if ip.Is4() {
		return ip.String()
	}
	p, err := ip.Prefix(64)
	if err != nil {
		return from
	}

	return p.String()
}

// waitingHosts are the hosts of one kind waiting for adoption: how many
// nobody knew, and the requests of the hosts in a state.
type waitingHosts struct {
	count func(context.Context) (int, error)
	joins func(ctx context.Context, state int32) ([]*api.HostJoin, error)
}

// makeRoom says whether a host nobody knew may wait beside those that do.
// What it answers is called once the host's row is added.
func (s Core) makeRoom(ctx context.Context, from string, w waitingHosts) (func(), error) {
	l := s.d.JoinLimits.filled()
	s.d.joins.making.Lock()
	release := s.d.joins.making.Unlock
	refuse := func(err error) (func(), error) {
		release()
		return nil, err
	}

	n, err := w.count(ctx)
	if err != nil {
		return refuse(err)
	}
	if n >= l.Pending {
		s.d.log().WarnContext(ctx, "join: refused, too many hosts are waiting for adoption", "waiting", n, "from", from)
		return refuse(status.Errorf(codes.ResourceExhausted, "%d hosts are waiting for adoption already; an operator adopts or erases them first", n))
	}
	if from == "" || n < l.PerAddress {
		return release, nil
	}
	rows, err := w.joins(ctx, hostPending)
	if err != nil {
		return refuse(err)
	}
	same := 0
	for _, j := range rows {
		if joinSource(j.GetSourceAddress()) == joinSource(from) {
			same++
		}
	}
	if same >= l.PerAddress {
		s.d.log().WarnContext(ctx, "join: refused, too many hosts of one address are waiting for adoption", "waiting", same, "from", from)
		return refuse(status.Errorf(codes.ResourceExhausted, "%d hosts from %s are waiting for adoption already; an operator adopts or erases them first", same, from))
	}

	return release, nil
}

// adoptedFor is the request an Adopt answers: the one with the key the
// operator looked at (§33.4). Join puts a request in a host's row for whoever
// names its hardware id, between the look and the word as well, so without a
// key it is refused where more than one waits. The key is read off the CSR the
// certificate will be for.
func adoptedFor(hj *api.HostJoin, seen string) (*api.HostJoin, error) {
	if len(hj.GetCsr()) == 0 || seen == "" && len(hj.GetOthers()) == 0 {
		return hj, nil // Nothing was said, or there is nothing to adopt, which is told next.
	}
	var keys []string
	for _, v := range append([]*api.HostJoin{hj}, hj.GetOthers()...) {
		key, err := csrKey(v.GetCsr())
		if err != nil {
			return nil, err
		}
		if key[:23] == seen { // As HostKey.Fingerprint shows it.
			return v, nil
		}
		keys = append(keys, key[:23]+" from "+v.GetSourceAddress())
	}
	if seen == "" {
		return nil, failed("%d keys ask for this host's hardware id: %s; name the one the host's own log prints (key_fingerprint)", len(keys), strings.Join(keys, ", "))
	}

	return nil, failed("the host waiting now has key %s, not %s: look at it again before adopting it", strings.Join(keys, ", "), seen)
}

const hostPending = int32(api.HostState_HOST_STATE_PENDING)

func (s Core) waitingNodes() waitingHosts {
	return waitingHosts{
		count: func(ctx context.Context) (int, error) {
			return s.ent(ctx).Node.Query().Where(node.StateEQ(hostPending), node.DateErasedIsNil()).Count(ctx)
		},
		joins: func(ctx context.Context, state int32) ([]*api.HostJoin, error) {
			rows, err := s.ent(ctx).Node.Query().Where(node.StateEQ(state), node.DateErasedIsNil()).All(ctx)
			out := make([]*api.HostJoin, 0, len(rows))
			for _, v := range rows {
				out = append(out, v.Join)
			}

			return out, err
		},
	}
}

func (s Core) waitingRelays() waitingHosts {
	return waitingHosts{
		count: func(ctx context.Context) (int, error) {
			return s.ent(ctx).Relay.Query().Where(relay.StateEQ(hostPending), relay.DateErasedIsNil()).Count(ctx)
		},
		joins: func(ctx context.Context, state int32) ([]*api.HostJoin, error) {
			rows, err := s.ent(ctx).Relay.Query().Where(relay.StateEQ(state), relay.DateErasedIsNil()).All(ctx)
			out := make([]*api.HostJoin, 0, len(rows))
			for _, v := range rows {
				out = append(out, v.Join)
			}

			return out, err
		},
	}
}

func (s Core) waitingSatellites() waitingHosts {
	return waitingHosts{
		count: func(ctx context.Context) (int, error) {
			return s.ent(ctx).Satellite.Query().Where(satellite.StateEQ(hostPending), satellite.DateErasedIsNil()).Count(ctx)
		},
		joins: func(ctx context.Context, state int32) ([]*api.HostJoin, error) {
			rows, err := s.ent(ctx).Satellite.Query().Where(satellite.StateEQ(state), satellite.DateErasedIsNil()).All(ctx)
			out := make([]*api.HostJoin, 0, len(rows))
			for _, v := range rows {
				out = append(out, v.Join)
			}

			return out, err
		},
	}
}

func (s Core) waitingProducers() waitingHosts {
	return waitingHosts{
		count: func(ctx context.Context) (int, error) {
			return s.ent(ctx).Producer.Query().Where(producer.StateEQ(hostPending), producer.DateErasedIsNil()).Count(ctx)
		},
		joins: func(ctx context.Context, state int32) ([]*api.HostJoin, error) {
			rows, err := s.ent(ctx).Producer.Query().Where(producer.StateEQ(state), producer.DateErasedIsNil()).All(ctx)
			out := make([]*api.HostJoin, 0, len(rows))
			for _, v := range rows {
				out = append(out, v.Join)
			}

			return out, err
		},
	}
}

func (s Core) waitingReaders() waitingHosts {
	return waitingHosts{
		count: func(ctx context.Context) (int, error) {
			return s.ent(ctx).Reader.Query().Where(reader.StateEQ(hostPending), reader.DateErasedIsNil()).Count(ctx)
		},
		joins: func(ctx context.Context, state int32) ([]*api.HostJoin, error) {
			rows, err := s.ent(ctx).Reader.Query().Where(reader.StateEQ(state), reader.DateErasedIsNil()).All(ctx)
			out := make([]*api.HostJoin, 0, len(rows))
			for _, v := range rows {
				out = append(out, v.Join)
			}

			return out, err
		},
	}
}

func (s Core) waitingCameraWorkers() waitingHosts {
	return waitingHosts{
		count: func(ctx context.Context) (int, error) {
			return s.ent(ctx).CameraWorker.Query().Where(cameraworker.StateEQ(hostPending), cameraworker.DateErasedIsNil()).Count(ctx)
		},
		joins: func(ctx context.Context, state int32) ([]*api.HostJoin, error) {
			rows, err := s.ent(ctx).CameraWorker.Query().Where(cameraworker.StateEQ(state), cameraworker.DateErasedIsNil()).All(ctx)
			out := make([]*api.HostJoin, 0, len(rows))
			for _, v := range rows {
				out = append(out, v.Join)
			}

			return out, err
		},
	}
}

// waitsAgain says whether an adopted host's row holds a request with a new
// key that nobody has answered (§33.4). As a host nobody knew is forgotten
// once it no longer asks, so is this.
func waitsAgain(hj *api.HostJoin, now time.Time, ttl time.Duration) bool {
	return hj.GetRejoin() && len(hj.GetCertificate()) == 0 && now.Sub(hj.GetDateJoined().AsTime()) < ttl
}

// pendingHosts is how many hosts wait for an operator to adopt them, by
// kind: those nobody knew, and those known that ask with a new key.
func (s Core) pendingHosts(ctx context.Context, now time.Time) map[string]int64 {
	out := map[string]int64{}
	ttl := s.d.JoinLimits.filled().TTL
	for kind, w := range map[string]waitingHosts{
		"node": s.waitingNodes(), "relay": s.waitingRelays(), "satellite": s.waitingSatellites(),
		"producer": s.waitingProducers(), "reader": s.waitingReaders(), "camera-worker": s.waitingCameraWorkers(),
	} {
		n, err := w.count(ctx)
		if err != nil {
			continue
		}
		known, err := w.joins(ctx, int32(api.HostState_HOST_STATE_ADOPTED))
		if err != nil {
			continue
		}
		for _, hj := range known {
			if waitsAgain(hj, now, ttl) {
				n++
			}
		}
		out[kind] = int64(n)
	}

	return out
}

// expireJoins removes the hosts that wait for adoption and have not asked
// for it within the TTL (§33.4): one that still runs asks every few seconds
// and each writes its row. The row goes for good, since nothing ever
// referred to it, and one adopted meanwhile is not pending any more.
func (j *Jobs) expireJoins(ctx context.Context, now time.Time) {
	before := now.Add(-j.d.JoinLimits.filled().TTL)
	for _, v := range []struct {
		kind   string
		remove func() (int, error)
	}{
		{"node", func() (int, error) {
			return j.d.Ent.Node.Delete().Where(node.StateEQ(hostPending), node.DateErasedIsNil(), node.DateUpdatedLT(before)).Exec(ctx)
		}},
		{"relay", func() (int, error) {
			return j.d.Ent.Relay.Delete().Where(relay.StateEQ(hostPending), relay.DateErasedIsNil(), relay.DateUpdatedLT(before)).Exec(ctx)
		}},
		{"satellite", func() (int, error) {
			return j.d.Ent.Satellite.Delete().Where(satellite.StateEQ(hostPending), satellite.DateErasedIsNil(), satellite.DateUpdatedLT(before)).Exec(ctx)
		}},
		{"producer", func() (int, error) {
			return j.d.Ent.Producer.Delete().Where(producer.StateEQ(hostPending), producer.DateErasedIsNil(), producer.DateUpdatedLT(before)).Exec(ctx)
		}},
		{"reader", func() (int, error) {
			return j.d.Ent.Reader.Delete().Where(reader.StateEQ(hostPending), reader.DateErasedIsNil(), reader.DateUpdatedLT(before)).Exec(ctx)
		}},
		{"camera-worker", func() (int, error) {
			return j.d.Ent.CameraWorker.Delete().Where(cameraworker.StateEQ(hostPending), cameraworker.DateErasedIsNil(), cameraworker.DateUpdatedLT(before)).Exec(ctx)
		}},
	} {
		n, err := v.remove()
		if err != nil {
			j.log().Warn("expire joins", "kind", v.kind, "err", err.Error())
		} else if n > 0 {
			j.log().Info("hosts nobody adopted and that no longer ask were removed", "kind", v.kind, "hosts", n)
		}
	}
}
