package core

import (
	"crypto/ed25519"
	"strings"
	"testing"
	"time"

	"github.com/lesomnus/z"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/payday/pdid"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/token"
	"github.com/lesomnus/shale/server/pd"
)

// pairFixture is a set of a site that says `site: x` of its relays, the
// producer that records it, and satellites and relays a test adds.
type pairFixture struct {
	t        *testing.T
	core     Core
	sink     pd.Sink
	set      *api.Set
	door     *api.Source
	producer pdid.Id
	now      time.Time
}

func newPairFixture(t *testing.T) *pairFixture {
	t.Helper()
	core, sink, tenant := producerAliasFixture(t)
	f := &pairFixture{t: t, core: core, sink: sink, now: time.Now()}
	core.d.Now = func() time.Time { return f.now }
	key, err := token.Generate("pair")
	require.NoError(t, err)
	core.d.Keys = &Keys{now: core.d.Now, at: f.now, signing: &key, public: map[string]ed25519.PublicKey{key.Kid: key.Public()}}
	ctx := t.Context()
	tref := api.TenantRef_builder{Id: tenant.GetId()}.Build()
	site, err := sink.Site().Add(ctx, api.SiteAddRequest_builder{Tenant: tref, Alias: "x", RelaySelector: map[string]string{"site": "x"}}.Build())
	require.NoError(t, err)
	f.set, err = sink.Set().Add(ctx, api.SetAddRequest_builder{Tenant: tref, Alias: "cams", Site: api.SiteRef_builder{Id: site.GetId()}.Build()}.Build())
	require.NoError(t, err)
	f.door, err = sink.Source().Add(ctx, api.SourceAddRequest_builder{
		Tenant: tref, Set: api.SetRef_builder{Id: f.set.GetId()}.Build(), Alias: "door", LiveCapable: z.Ptr(true),
	}.Build())
	require.NoError(t, err)
	f.producer = pdid.New(DomProducer)
	_, err = sink.Producer().Add(ctx, api.ProducerAddRequest_builder{
		Id: f.producer.Bytes(), Tenant: tref, Alias: "pi", HardwareId: "pi", State: api.HostState_HOST_STATE_ADOPTED,
		Set: api.SetRef_builder{Id: f.set.GetId()}.Build(), Site: api.SiteRef_builder{Id: site.GetId()}.Build(),
	}.Build())
	require.NoError(t, err)

	return f
}

func (f *pairFixture) relay(alias string, labels map[string]string) pdid.Id {
	f.t.Helper()
	id := pdid.New(DomRelay)
	_, err := f.sink.Relay().Add(f.t.Context(), api.RelayAddRequest_builder{
		Id: id.Bytes(), Alias: alias, HardwareId: alias, Labels: labels, State: api.HostState_HOST_STATE_ADOPTED, DateSeen: timestamppb.New(f.now),
		IngestAddress: "192.0.2.20:7430", Status: api.RelayStatus_builder{SatelliteFeeders: true, RewindBudget: 100}.Build(),
	}.Build())
	require.NoError(f.t, err)

	return id
}

func (f *pairFixture) satellite(alias string, selector map[string]string) pdid.Id {
	f.t.Helper()
	id := pdid.New(DomSatellite)
	_, err := f.sink.Satellite().Add(f.t.Context(), api.SatelliteAddRequest_builder{
		Id: id.Bytes(), Alias: alias, HardwareId: alias, State: api.HostState_HOST_STATE_ADOPTED, DateSeen: timestamppb.New(f.now),
		UploadAddress: "192.0.2.10:7460", RelaySelector: selector,
	}.Build())
	require.NoError(f.t, err)

	return id
}

// seen says how long ago a relay was last heard.
func (f *pairFixture) seen(relay pdid.Id, ago time.Duration) {
	f.t.Helper()
	_, err := f.sink.Relay().Patch(f.t.Context(), api.RelayPatchRequest_builder{
		Ref: api.RelayRef_builder{Id: relay.Bytes()}.Build(), DateSeen: timestamppb.New(f.now.Add(-ago)), DateUpdatedForce: z.Ptr(true),
	}.Build())
	require.NoError(f.t, err)
}

func (f *pairFixture) reaches(sat pdid.Id, selector map[string]string) {
	f.t.Helper()
	_, err := f.core.Satellite().Patch(as(pdid.New(DomHolder)), api.SatellitePatchRequest_builder{
		Ref: api.SatelliteRef_builder{Id: sat.Bytes()}.Build(), RelaySelector: selector, DateUpdatedForce: z.Ptr(true),
	}.Build())
	require.NoError(f.t, err)
}

func (f *pairFixture) row() *api.Producer {
	f.t.Helper()
	p, err := f.sink.Producer().Get(f.t.Context(), api.ProducerGetRequest_builder{Ref: api.ProducerRef_builder{Id: f.producer.Bytes()}.Build()}.Build())
	require.NoError(f.t, err)

	return p
}

// ask is the producer's heartbeat as far as its hosts go: the satellite
// first, then the relay.
func (f *pairFixture) ask() []byte {
	f.t.Helper()
	_, err := f.core.satelliteAssignment(f.t.Context(), f.producer, f.set, true)
	require.NoError(f.t, err)
	ra, err := f.core.relayAssignment(f.t.Context(), f.producer, f.set)
	require.NoError(f.t, err)
	require.Equal(f.t, ra.GetRelayId(), f.row().GetRelay().GetId())

	return ra.GetRelayId()
}

// hands reports that the producer hands `sat` the live of its source.
func (f *pairFixture) hands(sat pdid.Id) {
	f.t.Helper()
	_, err := f.sink.Producer().Patch(f.t.Context(), api.ProducerPatchRequest_builder{
		Ref: api.ProducerRef_builder{Id: f.producer.Bytes()}.Build(),
		Status: api.ProducerStatus_builder{Upload: api.UploadReport_builder{
			Via: "auto", SatelliteId: sat.Bytes(), LiveSources: [][]byte{f.door.GetId()}, LiveFeed: "auto",
		}.Build()}.Build(),
		DateUpdatedForce: z.Ptr(true),
	}.Build())
	require.NoError(f.t, err)
}

// beat is a satellite's heartbeat: what its row says it does not feed, and
// the feed it is given for the producer.
func (f *pairFixture) beat(sat pdid.Id, reported ...*api.Unfed) ([]*api.Unfed, *api.RelayAssignment) {
	f.t.Helper()
	resp, err := f.core.Satellite().Heartbeat(as(sat), api.SatelliteHeartbeatRequest_builder{
		Status: api.SatelliteStatus_builder{Unfed: reported}.Build(),
	}.Build())
	require.NoError(f.t, err)
	v, err := f.sink.Satellite().Get(f.t.Context(), api.SatelliteGetRequest_builder{Ref: api.SatelliteRef_builder{Id: sat.Bytes()}.Build()}.Build())
	require.NoError(f.t, err)
	var feed *api.RelayAssignment
	if ps := resp.GetProducers(); len(ps) == 1 {
		feed = ps[0].GetRelay()
	}

	return v.GetStatus().GetUnfed(), feed
}

// §41.2: a producer's relay is one that matches its site's relay_selector
// and its satellite's, with room before without; without a satellite, or
// with one that says nothing, the site's alone.
func TestRelayIsOneTheSatelliteReaches(t *testing.T) {
	near := map[string]string{"site": "x", "net": "near"}
	far := map[string]string{"site": "x", "net": "far"}

	t.Run("a satellite that says nothing", func(t *testing.T) {
		f := newPairFixture(t)
		r := f.relay("far", far)
		f.satellite("sat", nil)
		require.Equal(t, r.Bytes(), f.ask())
		f.relay("near", near)
		require.Equal(t, r.Bytes(), f.ask(), "sticky, as before")
	})
	t.Run("both selectors", func(t *testing.T) {
		f := newPairFixture(t)
		f.relay("far", far)
		f.relay("elsewhere", map[string]string{"site": "y", "net": "near"})
		r := f.relay("near", near)
		// Full, and still the only one that can be fed.
		_, err := f.sink.Relay().Patch(t.Context(), api.RelayPatchRequest_builder{
			Ref: api.RelayRef_builder{Id: r.Bytes()}.Build(), Status: api.RelayStatus_builder{RewindBudget: 1, RewindBytes: 1}.Build(), DateUpdatedForce: z.Ptr(true),
		}.Build())
		require.NoError(t, err)
		f.satellite("sat", map[string]string{"net": "near"})
		require.Equal(t, r.Bytes(), f.ask())
	})
	t.Run("the satellite is assigned after the relay", func(t *testing.T) {
		f := newPairFixture(t)
		other := f.relay("far", far)
		ra, err := f.core.relayAssignment(t.Context(), f.producer, f.set)
		require.NoError(t, err)
		require.Equal(t, other.Bytes(), ra.GetRelayId())
		r := f.relay("near", near)
		f.satellite("sat", map[string]string{"net": "near"})
		require.Equal(t, r.Bytes(), f.ask(), "its satellite changed")
	})
}

// §41.2, no relay matches both: the site's rule alone decides, the producer
// keeps the relay it has, and it moves once one its satellite reaches
// comes up, or the labels or the selector say so; between two its
// satellite reaches it is not moved.
func TestRelayWhenNoneIsReachable(t *testing.T) {
	near := map[string]string{"site": "x", "net": "near"}
	f := newPairFixture(t)
	far := f.relay("far", map[string]string{"site": "x", "net": "far"})
	elsewhere := f.relay("elsewhere", map[string]string{"site": "y", "net": "near"})
	sat := f.satellite("sat", map[string]string{"net": "near"})
	require.Equal(t, far.Bytes(), f.ask(), "the site's rule alone")
	updated := f.row().GetDateUpdated().AsTime()
	require.Equal(t, far.Bytes(), f.ask())
	require.Equal(t, updated, f.row().GetDateUpdated().AsTime(), "asked again, nothing is written")

	// One that matches both comes up.
	first := f.relay("first", near)
	require.Equal(t, first.Bytes(), f.ask())
	second := f.relay("second", near)
	require.Equal(t, first.Bytes(), f.ask(), "sticky between two it reaches")

	// It goes: the other the satellite reaches. That goes as well: the
	// site's rule alone, and back when one is heard again.
	f.seen(first, time.Hour)
	require.Equal(t, second.Bytes(), f.ask())
	f.seen(second, time.Hour)
	require.Equal(t, far.Bytes(), f.ask())
	f.seen(second, 0)
	require.Equal(t, second.Bytes(), f.ask())

	// The selector changes to what the far one carries.
	f.reaches(sat, map[string]string{"net": "far"})
	require.Equal(t, far.Bytes(), f.ask())
	_ = elsewhere

	// A producer that uploads directly has no satellite to match.
	_, err := f.core.satelliteAssignment(t.Context(), f.producer, f.set, false)
	require.NoError(t, err)
	f.reaches(sat, map[string]string{"net": "near"})
	ra, err := f.core.relayAssignment(t.Context(), f.producer, f.set)
	require.NoError(t, err)
	require.Equal(t, far.Bytes(), ra.GetRelayId())
}

// §39.2: an operator's move stands though the satellite's selector does not
// match, until the relay is down or the producer's satellite changes.
func TestRelayAnOperatorChose(t *testing.T) {
	f := newPairFixture(t)
	near := f.relay("near", map[string]string{"site": "x", "net": "near"})
	far := f.relay("far", map[string]string{"site": "x", "net": "far"})
	f.satellite("sat", map[string]string{"net": "near"})
	require.Equal(t, near.Bytes(), f.ask())

	ops := as(pdid.New(DomHolder))
	move := func(r pdid.Id) {
		t.Helper()
		_, err := f.core.Relay().Assign(ops, api.RelayAssignRequest_builder{
			Ref: api.RelayRef_builder{Id: r.Bytes()}.Build(), Producer: api.ProducerRef_builder{Id: f.producer.Bytes()}.Build(),
		}.Build())
		require.NoError(t, err)
	}
	move(far)
	require.True(t, f.row().GetRelayPinned())
	require.Equal(t, far.Bytes(), f.ask(), "where the operator put it")

	f.seen(far, time.Hour)
	require.Equal(t, near.Bytes(), f.ask(), "down")
	require.False(t, f.row().GetRelayPinned())
	f.seen(far, 0)
	require.Equal(t, near.Bytes(), f.ask())

	move(far)
	other := f.satellite("other", map[string]string{"net": "near"})
	_, err := f.core.Satellite().Assign(ops, api.SatelliteAssignRequest_builder{
		Ref: api.SatelliteRef_builder{Id: other.Bytes()}.Build(), Producer: api.ProducerRef_builder{Id: f.producer.Bytes()}.Build(),
	}.Build())
	require.NoError(t, err)
	require.Equal(t, near.Bytes(), f.ask(), "its satellite changed")

	// Neither is anybody's to patch.
	for _, req := range []*api.ProducerPatchRequest{
		api.ProducerPatchRequest_builder{RelayPinned: z.Ptr(true)}.Build(),
		api.ProducerPatchRequest_builder{Unfed: z.Ptr(api.UnfedReason_UNFED_REASON_RELAY_UNREACHABLE)}.Build(),
	} {
		req.SetRef(api.ProducerRef_builder{Id: f.producer.Bytes()}.Build())
		req.SetDateUpdatedForce(true)
		_, err := f.core.Producer().Patch(ops, req)
		require.Equal(t, codes.PermissionDenied, status.Code(err))
	}
}

// §41.8: a satellite is given no feed for a relay its selector does not
// match, and its row and the producer's say why; one it reports that it
// cannot connect to is said as well; both are taken back when they no
// longer hold.
func TestSatelliteUnfed(t *testing.T) {
	const unreachable, unconnected = api.UnfedReason_UNFED_REASON_RELAY_UNREACHABLE, api.UnfedReason_UNFED_REASON_RELAY_UNCONNECTED
	f := newPairFixture(t)
	far := f.relay("far", map[string]string{"site": "x", "net": "far"})
	sat := f.satellite("sat", map[string]string{"net": "near"})
	require.Equal(t, far.Bytes(), f.ask())

	unfed, feed := f.beat(sat)
	require.Empty(t, unfed, "a producer that hands nothing over lacks nothing")
	require.Nil(t, feed)

	f.hands(sat)
	began := f.now
	unfed, feed = f.beat(sat)
	require.Nil(t, feed, "no feed for a relay it cannot reach")
	require.Len(t, unfed, 1)
	require.Equal(t, f.producer.Bytes(), unfed[0].GetProducerId())
	require.Equal(t, far.Bytes(), unfed[0].GetRelayId())
	require.Equal(t, unreachable, unfed[0].GetReason())
	require.Equal(t, unreachable, f.row().GetUnfed())
	updated := f.row().GetDateUpdated().AsTime()
	f.now = f.now.Add(2 * time.Second)
	unfed, _ = f.beat(sat)
	require.Equal(t, began.UnixMicro(), unfed[0].GetDateSince().AsTime().UnixMicro(), "since it began")
	require.Equal(t, updated, f.row().GetDateUpdated().AsTime(), "written when it changes")

	// One it reaches: fed, and nothing to say.
	near := f.relay("near", map[string]string{"site": "x", "net": "near"})
	require.Equal(t, near.Bytes(), f.ask())
	unfed, feed = f.beat(sat)
	require.Empty(t, unfed)
	require.Equal(t, near.Bytes(), feed.GetRelayId())
	require.Zero(t, f.row().GetUnfed())

	// The selector says it reaches it, and it does not.
	report := func(producer, relay pdid.Id) *api.Unfed {
		return api.Unfed_builder{ProducerId: producer.Bytes(), RelayId: relay.Bytes(), Reason: unconnected, Error: strings.Repeat("é", 400), DateSince: timestamppb.New(began)}.Build()
	}
	unfed, feed = f.beat(sat, report(f.producer, near), report(pdid.New(DomProducer), near))
	require.NotNil(t, feed, "it goes on trying")
	require.Len(t, unfed, 1, "of the producers it serves")
	require.Equal(t, unconnected, unfed[0].GetReason())
	require.LessOrEqual(t, len(unfed[0].GetError()), maxUnfedError)
	require.Equal(t, unconnected, f.row().GetUnfed())
	unfed, _ = f.beat(sat, report(f.producer, far))
	require.Empty(t, unfed, "a relay the producer has left")
	require.Zero(t, f.row().GetUnfed())

	// Let go of by the satellite, the producer has nothing amiss.
	f.beat(sat, report(f.producer, near))
	require.Equal(t, unconnected, f.row().GetUnfed())
	_, err := f.core.satelliteAssignment(t.Context(), f.producer, f.set, false)
	require.NoError(t, err)
	require.Zero(t, f.row().GetUnfed())
}
