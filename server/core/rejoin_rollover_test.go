package core

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/pki"
)

// A request with another key that waits in an adopted host's row, which
// anybody who names its hardware id can make, does not hide the certificate
// the host goes on using from a CA rollover: the old CA stays until the host
// renewed, and the host is asked to (§33.5).
func TestRolloverSeesTheCertificateUnderARejoin(t *testing.T) {
	f := newCapFixture(t)
	d := f.core.d
	d.Kek = func() Kek { return make(Kek, 32) }
	d.CaSettle = time.Second
	ctx := t.Context()
	hosts := joiners(t, f)
	ids := map[string][]byte{}
	for _, h := range hosts {
		key, err := pki.NewHostKey()
		require.NoError(t, err)
		a, err := h.join(key)
		require.NoError(t, err)
		require.NoError(t, h.adopt(a.GetId()))
		ids[h.kind] = a.GetId()
	}
	// Every host reports the bundle it is handed.
	hold := func() *CaSet {
		set, err := d.Authorities().Reload(ctx)
		require.NoError(t, err)
		require.NoError(t, d.Ent.Producer.Update().SetCaHash(set.Hash).Exec(ctx))
		require.NoError(t, d.Ent.Reader.Update().SetCaHash(set.Hash).Exec(ctx))
		require.NoError(t, d.Ent.Node.Update().SetCaHash(set.Hash).Exec(ctx))
		require.NoError(t, d.Ent.Relay.Update().SetCaHash(set.Hash).Exec(ctx))
		require.NoError(t, d.Ent.Satellite.Update().SetCaHash(set.Hash).Exec(ctx))
		require.NoError(t, d.Ent.CameraWorker.Update().SetCaHash(set.Hash).Exec(ctx))
		return set
	}
	_, err := f.core.startRollover(ctx, f.now)
	require.NoError(t, err)
	hold()
	f.now = f.now.Add(time.Minute)
	require.NoError(t, f.core.caRollover(ctx, f.now))
	require.Equal(t, api.CertificateAuthorityPhase_CERTIFICATE_AUTHORITY_PHASE_REPLACING, hold().Phase)

	// Somebody asks in every host's name, and asks again.
	for _, h := range hosts {
		other, err := pki.NewHostKey()
		require.NoError(t, err)
		for range 2 {
			a, err := h.join(other)
			require.NoError(t, err)
			require.Equal(t, api.HostState_HOST_STATE_PENDING, a.GetState())
		}
		_ = ids
	}
	f.now = f.now.Add(time.Minute)
	require.NoError(t, f.core.caRollover(ctx, f.now))
	set := hold()
	waiting, _, err := f.core.caWaiting(ctx, set, f.now)
	require.NoError(t, err)
	kinds := []string{}
	for _, w := range waiting {
		require.True(t, w.GetOldCertificate())
		kinds = append(kinds, w.GetKind())
	}
	require.ElementsMatch(t, []string{"producer", "reader", "node", "relay", "satellite", "camera-worker"}, kinds)
	require.Equal(t, api.CertificateAuthorityPhase_CERTIFICATE_AUTHORITY_PHASE_REPLACING, set.Phase, "the CA the hosts' certificates are from was dropped")
}
