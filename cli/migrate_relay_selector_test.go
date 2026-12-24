package cli

import (
	"context"
	"testing"

	"github.com/lesomnus/payday/pdid"
	"github.com/stretchr/testify/require"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/ent"
	"github.com/lesomnus/shale/server/bare"
	"github.com/lesomnus/shale/server/core"
	"github.com/lesomnus/shale/server/pd"
)

// TestMigrateAddsRelaySelector is a database from before a satellite had a
// relay_selector (§41.2), with a satellite and a producer in it: the
// columns are added, the satellite says nothing of relays, which is any,
// and the producer is as it was.
func TestMigrateAddsRelaySelector(t *testing.T) {
	ctx := context.Background()
	s := sqliteServer(t, ctx)
	require.NoError(t, Migrate(ctx, s))
	sink, err := pd.NewSink(ent.NewClient(ent.Driver(s.Drv)), bare.WithMinter(pd.Minter()))
	require.NoError(t, err)
	tenant, err := sink.Tenant().Add(ctx, api.TenantAddRequest_builder{Alias: "acme"}.Build())
	require.NoError(t, err)
	sat, pi := pdid.New(core.DomSatellite), pdid.New(core.DomProducer)
	_, err = sink.Satellite().Add(ctx, api.SatelliteAddRequest_builder{Id: sat.Bytes(), Alias: "sat", HardwareId: "sat", Labels: map[string]string{"zone": "a"}}.Build())
	require.NoError(t, err)
	_, err = sink.Producer().Add(ctx, api.ProducerAddRequest_builder{
		Id: pi.Bytes(), Tenant: api.TenantRef_builder{Id: tenant.GetId()}.Build(), Alias: "pi", HardwareId: "pi", Satellite: api.SatelliteRef_builder{Id: sat.Bytes()}.Build(),
	}.Build())
	require.NoError(t, err)

	for _, q := range []string{
		`ALTER TABLE satellite DROP COLUMN relay_selector`,
		`ALTER TABLE producer DROP COLUMN unfed`,
		`ALTER TABLE producer DROP COLUMN relay_pinned`,
	} {
		_, err := s.Db.ExecContext(ctx, q)
		require.NoError(t, err, q)
	}
	require.NoError(t, Migrate(ctx, s))

	v, err := sink.Satellite().Get(ctx, api.SatelliteGetRequest_builder{Ref: api.SatelliteRef_builder{Id: sat.Bytes()}.Build()}.Build())
	require.NoError(t, err)
	require.Equal(t, map[string]string{"zone": "a"}, v.GetLabels())
	require.Empty(t, v.GetRelaySelector())
	p, err := sink.Producer().Get(ctx, api.ProducerGetRequest_builder{Ref: api.ProducerRef_builder{Id: pi.Bytes()}.Build()}.Build())
	require.NoError(t, err)
	require.Equal(t, sat.Bytes(), p.GetSatellite().GetId())
	require.Zero(t, p.GetUnfed())
	require.False(t, p.GetRelayPinned())
}
