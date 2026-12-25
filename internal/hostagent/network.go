package hostagent

import (
	"slices"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/hostnet"
)

// ReportEvery is how often a host says its interfaces again though they
// have not changed: a CP that was upgraded since, and did not know the field
// when it was told, learns them without the host restarting.
const ReportEvery = 10 * time.Minute

// Interfaces lists the machine's interfaces and addresses, which a node, a
// relay or a satellite reports for the address resolver to choose from
// (§34.10).
func Interfaces() []*api.HostInterface { return hostnet.All() }

// network is what this host last told the CP of its interfaces.
type network struct {
	mu   sync.Mutex
	said []*api.HostInterface
	at   time.Time
}

// Reachable is the interfaces a producer, a reader or a camera worker
// reports (§34.10): those another machine might reach it on.
func (a *Agent) Reachable() []*api.HostInterface {
	if a.Network != nil {
		return a.Network()
	}

	return hostnet.Reachable()
}

// Moved is what a heartbeat is to say of the interfaces: all of them when
// they are not what the CP was last told, since this host started or joined
// or in ReportEvery, and nothing otherwise. The heartbeat calls told once
// the CP answered it.
func (a *Agent) Moved() (ifs []*api.HostInterface, told func()) {
	now := a.now()
	ifs = a.Reachable()
	n := &a.network
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.at.IsZero() && now.Sub(n.at) < ReportEvery && slices.EqualFunc(n.said, ifs, func(a, b *api.HostInterface) bool { return proto.Equal(a, b) }) {
		return nil, func() {}
	}

	return ifs, func() {
		n.mu.Lock()
		defer n.mu.Unlock()
		n.said, n.at = ifs, now
	}
}

// joined forgets what was told: the row may be another.
func (n *network) joined() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.at = time.Time{}
}
