package e2e_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/lesomnus/z"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/payday/pdid"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/cmd"
	"github.com/lesomnus/shale/internal/pki"
	"github.com/lesomnus/shale/internal/producer"
	"github.com/lesomnus/shale/internal/relay"
	"github.com/lesomnus/shale/internal/satellite"
	"github.com/lesomnus/shale/internal/storage"
)

// A host the CP no longer recognizes joins again by itself (§33.4), over
// real TLS, where certificates and their serials decide.

// hostRow is what the tests read and write of a host's row, whatever its
// kind.
type hostRow struct {
	Id     pdid.Id
	Join   *api.HostJoin
	Serial string
	Seen   time.Time
}

// rejoining is a host of one kind running in this process.
type rejoining struct {
	kind  string
	state string
	id    func() pdid.Id
	get   func(ctx context.Context, id pdid.Id) (hostRow, error)
	// restore has the row record another certificate, as an older copy of
	// the database does; due has the CP ask for a renewal.
	restore func(ctx context.Context, v hostRow) error
	due     func(ctx context.Context, id pdid.Id) error
	erase   func(ctx context.Context, id pdid.Id) error
}

func (h rejoining) serial(t *testing.T) string {
	t.Helper()
	chain, err := pki.Store{Dir: h.state}.Cert()
	require.NoError(t, err)
	if len(chain) == 0 {
		return ""
	}

	return pki.Serial(chain[0])
}

// runs starts a host and stops it with the test.
func runs(t *testing.T, run func(context.Context) error, ready <-chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	select {
	case <-ready:
	case err := <-done:
		done <- err
		t.Fatalf("the host ended: %v", err)
	case <-time.After(30 * time.Second):
		t.Fatal("the host did not come up")
	}
}

func rejoiningNode(t *testing.T, s *cmd.Server, cp string) rejoining {
	t.Helper()
	dir := t.TempDir()
	n, err := storage.New(storage.Config{
		StateDir: dir, Cp: cp, CaHash: pki.Fingerprint(s.CA.Cert), HardwareId: "rejoin-node",
		Addr: "127.0.0.1:0", ControlAddr: "127.0.0.1:0",
		Sinks:             []storage.SinkConfig{{Path: t.TempDir(), Capacity: 1 << 30, Device: "disk-rejoin"}},
		HeartbeatInterval: 200 * time.Millisecond, Limits: storage.DefaultLimits,
		Log: slog.Default().With("node", "rejoin"),
	})
	require.NoError(t, err)
	runs(t, n.Run, n.Ready)
	v := s.Ungated.Node()
	ref := func(id pdid.Id) *api.NodeRef { return api.NodeRef_builder{Id: id.Bytes()}.Build() }

	return rejoining{
		kind: "node", state: dir, id: n.Id,
		get: func(ctx context.Context, id pdid.Id) (hostRow, error) {
			r, err := v.Get(ctx, api.NodeGetRequest_builder{Ref: ref(id)}.Build())
			return hostRow{id, r.GetJoin(), r.GetCertSerial(), r.GetDateSeen().AsTime()}, err
		},
		restore: func(ctx context.Context, r hostRow) error {
			_, err := v.Patch(ctx, api.NodePatchRequest_builder{Ref: ref(r.Id), Join: r.Join, CertSerial: z.Ptr(r.Serial), DateUpdatedForce: z.Ptr(true)}.Build())
			return err
		},
		due: func(ctx context.Context, id pdid.Id) error {
			_, err := v.Patch(ctx, api.NodePatchRequest_builder{Ref: ref(id), DateAdopted: timestamppb.New(time.Now().Add(-89 * 24 * time.Hour)), DateCertExpired: timestamppb.New(time.Now().Add(24 * time.Hour)), DateUpdatedForce: z.Ptr(true)}.Build())
			return err
		},
		erase: func(ctx context.Context, id pdid.Id) error { _, err := v.Erase(ctx, ref(id)); return err },
	}
}

func rejoiningRelay(t *testing.T, s *cmd.Server, cp string) rejoining {
	t.Helper()
	dir := t.TempDir()
	n, err := relay.New(relay.Config{
		StateDir: dir, Cp: cp, CaHash: pki.Fingerprint(s.CA.Cert), HardwareId: "rejoin-relay",
		IngestAddr: "127.0.0.1:0", WhepAddr: "127.0.0.1:0", IdleStop: time.Second,
		HeartbeatInterval: 200 * time.Millisecond, Log: slog.Default().With("relay", "rejoin"),
	})
	require.NoError(t, err)
	runs(t, n.Run, n.Ready)
	v := s.Ungated.Relay()
	ref := func(id pdid.Id) *api.RelayRef { return api.RelayRef_builder{Id: id.Bytes()}.Build() }

	return rejoining{
		kind: "relay", state: dir, id: n.Id,
		get: func(ctx context.Context, id pdid.Id) (hostRow, error) {
			r, err := v.Get(ctx, api.RelayGetRequest_builder{Ref: ref(id)}.Build())
			return hostRow{id, r.GetJoin(), r.GetCertSerial(), r.GetDateSeen().AsTime()}, err
		},
		restore: func(ctx context.Context, r hostRow) error {
			_, err := v.Patch(ctx, api.RelayPatchRequest_builder{Ref: ref(r.Id), Join: r.Join, CertSerial: z.Ptr(r.Serial), DateUpdatedForce: z.Ptr(true)}.Build())
			return err
		},
		due: func(ctx context.Context, id pdid.Id) error {
			_, err := v.Patch(ctx, api.RelayPatchRequest_builder{Ref: ref(id), DateAdopted: timestamppb.New(time.Now().Add(-89 * 24 * time.Hour)), DateCertExpired: timestamppb.New(time.Now().Add(24 * time.Hour)), DateUpdatedForce: z.Ptr(true)}.Build())
			return err
		},
		erase: func(ctx context.Context, id pdid.Id) error { _, err := v.Erase(ctx, ref(id)); return err },
	}
}

func rejoiningSatellite(t *testing.T, s *cmd.Server, cp string) rejoining {
	t.Helper()
	dir := t.TempDir()
	n, err := satellite.New(satellite.Config{
		StateDir: dir, Cp: cp, CaHash: pki.Fingerprint(s.CA.Cert), HardwareId: "rejoin-satellite",
		Addr: "127.0.0.1:0", HeartbeatInterval: 200 * time.Millisecond, Log: slog.Default().With("satellite", "rejoin"),
	})
	require.NoError(t, err)
	runs(t, n.Run, n.Ready)
	v := s.Ungated.Satellite()
	ref := func(id pdid.Id) *api.SatelliteRef { return api.SatelliteRef_builder{Id: id.Bytes()}.Build() }

	return rejoining{
		kind: "satellite", state: dir, id: n.Id,
		get: func(ctx context.Context, id pdid.Id) (hostRow, error) {
			r, err := v.Get(ctx, api.SatelliteGetRequest_builder{Ref: ref(id)}.Build())
			return hostRow{id, r.GetJoin(), r.GetCertSerial(), r.GetDateSeen().AsTime()}, err
		},
		restore: func(ctx context.Context, r hostRow) error {
			_, err := v.Patch(ctx, api.SatellitePatchRequest_builder{Ref: ref(r.Id), Join: r.Join, CertSerial: z.Ptr(r.Serial), DateUpdatedForce: z.Ptr(true)}.Build())
			return err
		},
		due: func(ctx context.Context, id pdid.Id) error {
			_, err := v.Patch(ctx, api.SatellitePatchRequest_builder{Ref: ref(id), DateAdopted: timestamppb.New(time.Now().Add(-89 * 24 * time.Hour)), DateCertExpired: timestamppb.New(time.Now().Add(24 * time.Hour)), DateUpdatedForce: z.Ptr(true)}.Build())
			return err
		},
		erase: func(ctx context.Context, id pdid.Id) error { _, err := v.Erase(ctx, ref(id)); return err },
	}
}

// A node, a relay and a satellite, through what the CP can forget of them:
// the certificate they hold, after its database came back from a copy older
// than their last renewal; and the row itself, after an erase.
func TestHostRejoinsWhenTheControlPlaneForgetsIt(t *testing.T) {
	s, _, cluster := rolloverControl(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	for _, make := range []func(*testing.T, *cmd.Server, string) rejoining{rejoiningNode, rejoiningRelay, rejoiningSatellite} {
		h := make(t, s, cluster)
		t.Run(h.kind, func(t *testing.T) {
			x := require.New(t)
			id := h.id()
			// heard waits for the row and the host to agree on a certificate
			// that is not `not`, and for a heartbeat made with it.
			heard := func(id pdid.Id, not, msg string) hostRow {
				t.Helper()
				var row hostRow
				since := time.Now()
				x.Eventually(func() bool {
					v, err := h.get(ctx, id)
					row = v
					return err == nil && row.Serial != not && row.Serial == h.serial(t) && row.Seen.After(since)
				}, 20*time.Second, 50*time.Millisecond, msg)

				return row
			}
			first := heard(id, "", "adopted, and heard from")

			// The database comes back from before the renewal.
			x.NoError(h.due(ctx, id))
			heard(id, first.Serial, "renewed")
			x.NoError(h.restore(ctx, first))
			back := heard(id, "", "it goes on with the certificate the row records")
			x.Equal(first.Serial, back.Serial)
			x.Equal(id, h.id(), "the same row, and nobody was asked")

			// Erased, it is a new host.
			x.NoError(h.erase(ctx, id))
			x.Eventually(func() bool { return h.id() != id }, 20*time.Second, 50*time.Millisecond, "it joins again, as a new one")
			heard(h.id(), "", "adopted as development mode adopts, and heard from")
		})
	}
}

// An erased producer goes on recording: it joins again with the key it has,
// waits for an operator with its segments in RAM, and uploads them once it
// is adopted for its set. Adopted for another set, it records for that one
// and starts over (ErrReplaced).
func TestProducerRejoinsAndLosesNothing(t *testing.T) {
	sample := samplePath(t)
	x := require.New(t)
	s, tenant, cluster := rolloverControl(t)
	ctx, cancel := context.WithTimeout(context.Background(), 7*time.Minute)
	defer cancel()
	admin := following(t, s, tenant, "@acme/admin")
	ops := following(t, s, cluster, "@cluster/ops")
	up, err := api.NewUploadPolicyServiceClient(ops).Add(ctx, api.UploadPolicyAddRequest_builder{
		Alias: "small", Version: 1,
		Bounds: api.UploadBounds_builder{MinLamina: 256 << 10, TargetLamina: 512 << 10, MaxLamina: 2 << 20}.Build(),
	}.Build())
	x.NoError(err)
	_, err = api.NewUploadPolicyServiceClient(ops).Activate(ctx, api.UploadPolicyActivateRequest_builder{Ref: api.UploadPolicyRef_builder{Id: up.GetId()}.Build()}.Build())
	x.NoError(err)
	rejoiningNode(t, s, cluster)

	newSet := func(alias string) *api.Set {
		v, err := api.NewSetServiceClient(admin).Add(ctx, api.SetAddRequest_builder{Tenant: api.TenantRef_builder{Alias: z.Ptr("acme")}.Build(), Alias: alias}.Build())
		x.NoError(err)
		return v
	}
	lobby, yard := newSet("lobby"), newSet("yard")

	state := t.TempDir()
	cfg := producer.Config{
		StateDir: state, Cp: tenant, CaHash: pki.Fingerprint(s.CA.Cert), HardwareId: "rejoin-producer",
		Sources:           []producer.SourceConfig{{Alias: "door", Input: "raw:" + sample, Fps: 30, MaxBitrate: 2_000_000, Format: "h264"}},
		HeartbeatInterval: 200 * time.Millisecond,
		AllocationHorizon: 5 * time.Second,
		Buffer:            256 << 20,
	}
	start := func() (*producer.Producer, chan error, context.CancelFunc) {
		p, err := producer.New(cfg)
		x.NoError(err)
		run, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- p.Run(run); close(done) }()
		t.Cleanup(func() { stop(); <-done })

		return p, done, stop
	}
	// waiting is the producer that waits for an operator, one whose row is
	// not `not`.
	producers := api.NewProducerServiceClient(admin)
	waiting := func(not []byte) *api.Producer {
		t.Helper()
		var out *api.Producer
		x.Eventually(func() bool {
			vs, err := producers.List(ctx, api.ProducerListRequest_builder{Size: 10}.Build())
			if err != nil {
				return false
			}
			for _, v := range vs.GetItems() {
				if len(v.GetJoin().GetCertificate()) == 0 && string(v.GetId()) != string(not) {
					out = v
					return true
				}
			}

			return false
		}, 30*time.Second, 50*time.Millisecond, "a producer waits for adoption")

		return out
	}
	adopt := func(v *api.Producer, set *api.Set) {
		t.Helper()
		_, err := producers.Adopt(ctx, api.ProducerAdoptRequest_builder{Ref: api.ProducerRef_builder{Id: v.GetId()}.Build(), Set: api.SetRef_builder{Id: set.GetId()}.Build()}.Build())
		x.NoError(err)
	}
	erase := func(v *api.Producer) {
		t.Helper()
		_, err := producers.Erase(ctx, api.ProducerRef_builder{Id: v.GetId()}.Build())
		x.NoError(err)
	}
	stores := func(p *producer.Producer, msg string) {
		t.Helper()
		was := p.Stats().Stored
		x.Eventually(func() bool { return p.Stats().Stored > was+1 }, 90*time.Second, 100*time.Millisecond, msg)
	}

	p, done, stop := start()
	first := waiting(nil)
	key := first.GetJoin().GetKeyFingerprint()
	adopt(first, lobby)
	stores(p, "it records")

	// Erased while it runs. The allocations it has carry it for a while.
	erase(first)
	second := waiting(first.GetId())
	x.Equal(key, second.GetJoin().GetKeyFingerprint(), "the key the host always printed")
	x.Eventually(func() bool { return p.Stats().Held > 512<<10 }, 2*time.Minute, 100*time.Millisecond, "it goes on recording into RAM while it waits")
	adopt(second, lobby)
	stores(p, "what it held, and what it records now, is stored")
	x.Zero(p.Stats().Lost, "nothing is lost")
	stop()
	x.NoError(<-done)

	// Its certificate runs out while it is off: known host, new key.
	st := pki.Store{Dir: state}
	k, err := st.Key()
	x.NoError(err)
	csr, err := k.CSR("producer")
	x.NoError(err)
	id := mustPdid(t, second.GetId())
	expired, err := s.CA.IssueHost(csr, id, pki.Names{}, time.Now().Add(-pki.HostLifetime-time.Hour))
	x.NoError(err)
	x.NoError(st.SetCert(pki.EncodeCerts(expired), s.CA.Bundle()))
	ref := api.ProducerRef_builder{Id: second.GetId()}.Build()
	row, err := s.Ungated.Producer().Get(ctx, api.ProducerGetRequest_builder{Ref: ref}.Build())
	x.NoError(err)
	row.GetJoin().SetCertificate(pki.EncodeCerts(expired))
	_, err = s.Ungated.Producer().Patch(ctx, api.ProducerPatchRequest_builder{Ref: ref, Join: row.GetJoin(), CertSerial: z.Ptr(pki.Serial(expired)), DateUpdatedForce: z.Ptr(true)}.Build())
	x.NoError(err)
	p, done, _ = start()
	third := waiting(nil)
	x.Equal(second.GetId(), third.GetId(), "known host: the same row")
	x.True(third.GetJoin().GetRejoin())
	x.NotEqual(key, third.GetJoin().GetKeyFingerprint(), "new key")
	adopt(third, lobby)
	stores(p, "it records again")

	// Erased, and adopted for another set.
	erase(third)
	fourth := waiting(third.GetId())
	adopt(fourth, yard)
	select {
	case err := <-done:
		x.ErrorIs(err, producer.ErrReplaced)
	case <-time.After(60 * time.Second):
		t.Fatal("it went on for the set it was in before")
	}
	// Its configuration names a source of the new set: an alias is one
	// source's in a tenant.
	cfg.Sources[0].Alias = "gate"
	p, _, _ = start()
	stores(p, "started over, it records for its new set")
}

// A node whose certificate ran out while it runs joins again with a new
// key, and is the node it was.
func TestNodeRejoinsWithAnExpiredCertificate(t *testing.T) {
	x := require.New(t)
	s, _, cluster := rolloverControl(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	h := rejoiningNode(t, s, cluster)
	id := h.id()
	st := pki.Store{Dir: h.state}
	k, err := st.Key()
	x.NoError(err)
	csr, err := k.CSR("node")
	x.NoError(err)
	expired, err := s.CA.IssueHost(csr, id, pki.Names{}, time.Now().Add(-pki.HostLifetime-time.Hour))
	x.NoError(err)
	row, err := h.get(ctx, id)
	x.NoError(err)
	row.Join.SetCertificate(pki.EncodeCerts(expired))
	row.Serial = pki.Serial(expired)
	// The row first: while the CP still takes the certificate it issued, a
	// heartbeat that finds an expired one in the store renews it.
	x.NoError(h.restore(ctx, row))
	x.NoError(st.SetCert(pki.EncodeCerts(expired), s.CA.Bundle()))

	ops := following(t, s, cluster, "@cluster/ops")
	since := time.Now()
	x.Eventually(func() bool {
		v, err := h.get(ctx, id)
		if err != nil {
			return false
		}
		if v.Join.GetRejoin() && len(v.Join.GetCertificate()) == 0 {
			_, err := api.NewNodeServiceClient(ops).Adopt(ctx, api.NodeAdoptRequest_builder{Ref: api.NodeRef_builder{Id: id.Bytes()}.Build()}.Build())
			x.NoError(err)

			return false
		}

		return v.Join.GetKeyFingerprint() != k.Fingerprint() && v.Serial == h.serial(t) && v.Seen.After(since)
	}, 30*time.Second, 100*time.Millisecond, "adopted for its new key, under its row")
	x.Equal(id, h.id())
}
