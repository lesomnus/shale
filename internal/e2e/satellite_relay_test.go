package e2e_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/lesomnus/z"
	"github.com/stretchr/testify/require"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/producer"
)

// TestSatelliteRelaySelector is §41.2's pair: a satellite whose
// relay_selector one of three relays matches has its producer's live there,
// and feeds it. When no relay matches any more, the producer stays on the
// relay it has and feeds it itself, and its row and the satellite's say so;
// when another relay comes to match, the producer moves to it at its next
// heartbeat, and the satellite feeds that one.
func TestSatelliteRelaySelector(t *testing.T) {
	c := start(t, noBuiltInSatellite)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ops := c.dialCluster(c.operator())
	relays := api.NewRelayServiceClient(ops)
	sats := api.NewSatelliteServiceClient(ops)
	producers := api.NewProducerServiceClient(c.dial("@acme/admin"))

	// The relay of `serve all` is the third, and says nothing of itself.
	near, _ := c.startRelay("near")
	far, _ := c.startRelay("far")
	label := func(id []byte, net string) {
		t.Helper()
		require.Eventually(t, func() bool {
			r, err := relays.Get(ctx, api.RelayGetRequest_builder{Ref: api.RelayRef_builder{Id: id}.Build()}.Build())
			if err != nil || r.GetState() != api.HostState_HOST_STATE_ADOPTED || !r.GetStatus().GetSatelliteFeeders() {
				return false
			}
			_, err = relays.Patch(ctx, api.RelayPatchRequest_builder{
				Ref: api.RelayRef_builder{Id: id}.Build(), Labels: map[string]string{"net": net}, DateUpdatedForce: z.Ptr(true),
			}.Build())

			return err == nil
		}, 30*time.Second, 200*time.Millisecond, "the relay is adopted and labeled")
	}
	label(near.Id().Bytes(), "near")
	label(far.Id().Bytes(), "far")

	sat, _ := c.startSatellite("sat", filepath.Join(t.TempDir(), "sat"))
	ref := api.SatelliteRef_builder{Id: sat.Id().Bytes()}.Build()
	untilOK(t, func() (*api.Satellite, error) {
		return sats.Patch(ctx, api.SatellitePatchRequest_builder{Ref: ref, RelaySelector: map[string]string{"net": "near"}, DateUpdatedForce: z.Ptr(true)}.Build())
	})

	p, set := c.satelliteLive(ctx, "door", "av.mp4", producer.ViaSatellite)
	fedBy(t, sat, p, "door")
	row := func() *api.Producer {
		t.Helper()
		vs := untilOK(t, func() (*api.ProducerListResponse, error) {
			return producers.List(ctx, api.ProducerListRequest_builder{Size: 50}.Build())
		})
		for _, v := range vs.GetItems() {
			if string(v.GetSet().GetId()) == string(set.GetId()) {
				return v
			}
		}
		t.Fatal("the producer has no row")
		return nil
	}
	require.Equal(t, near.Id().Bytes(), row().GetRelay().GetId(), "the one relay the satellite reaches")
	require.Equal(t, sat.Id().Bytes(), row().GetSatellite().GetId())
	require.Zero(t, row().GetUnfed())
	live := c.liveOf(ctx, set)
	require.Equal(t, near.Id().Bytes(), live.GetRelayId())
	v := watch(t, live)
	v.video(t, 100, 20*time.Second)
	require.Zero(t, p.LiveSent("door"), "the satellite feeds it")

	// None matches: the producer's own stream feeds the relay it has.
	label(near.Id().Bytes(), "gone")
	require.Eventually(t, func() bool { return row().GetUnfed() == api.UnfedReason_UNFED_REASON_RELAY_UNREACHABLE }, 20*time.Second, 200*time.Millisecond, "the producer's row says so")
	satRow := untilOK(t, func() (*api.Satellite, error) {
		return sats.Get(ctx, api.SatelliteGetRequest_builder{Ref: ref}.Build())
	})
	require.Len(t, satRow.GetStatus().GetUnfed(), 1)
	require.Equal(t, row().GetId(), satRow.GetStatus().GetUnfed()[0].GetProducerId())
	require.Equal(t, near.Id().Bytes(), satRow.GetStatus().GetUnfed()[0].GetRelayId())
	require.Eventually(t, func() bool { return p.LiveSent("door") > 0 }, 20*time.Second, 100*time.Millisecond, "the producer's tee feeds it")
	time.Sleep(3 * time.Second) // three of the producer's heartbeats
	require.Equal(t, near.Id().Bytes(), row().GetRelay().GetId(), "it stays where it is")
	v.video(t, 50, 20*time.Second)
	v.close()

	// Another comes to match: there, and fed by the satellite again.
	label(far.Id().Bytes(), "near")
	require.Eventually(t, func() bool { return string(row().GetRelay().GetId()) == string(far.Id().Bytes()) }, 20*time.Second, 200*time.Millisecond, "moved to the relay the satellite reaches")
	require.Eventually(t, func() bool { return row().GetUnfed() == api.UnfedReason_UNFED_REASON_UNSPECIFIED }, 20*time.Second, 200*time.Millisecond)
	fedBy(t, sat, p, "door")
	live = c.liveOf(ctx, set)
	require.Equal(t, far.Id().Bytes(), live.GetRelayId())
	v = watch(t, live)
	defer v.close()
	_, before, _ := sat.Live()
	v.video(t, 100, 20*time.Second)
	_, after, _ := sat.Live()
	require.Greater(t, after, before, "from the satellite")
}
