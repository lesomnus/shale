package core

import (
	"context"
	"testing"

	"github.com/lesomnus/z"
	"github.com/stretchr/testify/require"

	"github.com/lesomnus/shale/api"
)

// Locate puts its request beside the labels the device has by then: a label
// written while it is at it waits, and is not written over (#411).
func TestLocateHoldsTheDevice(t *testing.T) {
	onCap(t, func(t *testing.T, f *capFixture) {
		sk, err := f.client.Sink.Get(t.Context(), f.sinks[0].Uuid())
		require.NoError(t, err)
		ref := api.DeviceRef_builder{Id: sk.DeviceId[:]}.Build()
		get := func() map[string]string {
			d, err := f.sink.Device().Get(t.Context(), api.DeviceGetRequest_builder{Ref: ref}.Build())
			require.NoError(t, err)
			return d.GetLabels()
		}
		heldOpen(t, func(fn func(context.Context)) { f.core.d.locateHeld = fn }, func() error {
			_, err := f.core.Device().Locate(f.ctx, api.DeviceLocateRequest_builder{Ref: ref}.Build())
			return err
		}, func() error {
			_, err := f.sink.Device().Patch(t.Context(), api.DevicePatchRequest_builder{Ref: ref, Labels: map[string]string{"rack": "7"}, DateUpdatedForce: z.Ptr(true)}.Build())
			return err
		})
		require.Equal(t, map[string]string{"rack": "7"}, get())
		_, err = f.core.Device().Locate(f.ctx, api.DeviceLocateRequest_builder{Ref: ref}.Build())
		require.NoError(t, err)
		require.Equal(t, map[string]string{"rack": "7", LabelLocate: "on"}, get())
	})
}
