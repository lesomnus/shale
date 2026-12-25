package tplink

import (
	"context"
	"encoding/json"
	"errors"
	"net/netip"
	"reflect"
	"testing"

	"github.com/lesomnus/shale/camera"
	"github.com/lesomnus/shale/internal/cameratest"
)

func c320Hint() camera.DeviceHint {
	return camera.DeviceHint{Manufacturer: "TP-Link", Model: "EasyCam C320", Hardware: "1.0", Firmware: "1.2.0 Build 251020 Rel.55235n"}
}

func newC320Fixture(t *testing.T) *initializationFixture {
	f := newInitializationFixture(t)
	f.model, f.firmware = c320Hint().Model, c320Hint().Firmware
	return f
}

func TestC320FirmwareBoundary(t *testing.T) {
	for _, firmware := range []string{"1.2.0 Build251020 Rel.55235n", "1.2.0 Build 251020 Rel.55235n", "1.2.0 Build251020", "1.2.0 Build 251020"} {
		h := c320Hint()
		h.Firmware = firmware
		if got := deviceProfile(h); got != ProfileC320V120 {
			t.Errorf("qualified firmware %q selected %q", firmware, got)
		}
	}
	// 1.2.2 Build260624 is qualified on the C420, which says nothing here.
	for _, firmware := range []string{"", "1.2.0 Build251021 Rel.55235n", "1.2.0 Build251020 Rel.unknown", "1.2.0 Build251020-extra", "1.2.0 Build2510200", "1.2.1 Build251020 Rel.55235n", "1.2.2 Build260624", "1.2.2 Build 260624 Rel.39352n"} {
		h := c320Hint()
		h.Firmware = firmware
		if Match(h) {
			t.Errorf("unqualified firmware %q was matched", firmware)
		}
	}
	for name, edit := range map[string]func(*camera.DeviceHint){
		"manufacturer":   func(h *camera.DeviceHint) { h.Manufacturer = "other" },
		"neighbor model": func(h *camera.DeviceHint) { h.Model = "EasyCam C325" },
		"model suffix":   func(h *camera.DeviceHint) { h.Model = "EasyCam C320 other" },
		"family name":    func(h *camera.DeviceHint) { h.Model = "EasyCam" },
		"scope spelling": func(h *camera.DeviceHint) { h.Model = "EasyCam-C320" },
		"hardware":       func(h *camera.DeviceHint) { h.Hardware = "2.0" },
		"no hardware":    func(h *camera.DeviceHint) { h.Hardware = "" },
	} {
		h := c320Hint()
		edit(&h)
		if Match(h) {
			t.Errorf("unqualified %s was matched", name)
		}
	}
}

func TestC320ActivationSelection(t *testing.T) {
	for _, tc := range []struct {
		name, profile string
		hint          camera.DeviceHint
		allowed       bool
	}{
		{"pinned-fresh", ProfileC320V120, camera.DeviceHint{}, true},
		{"exact-identity", "", c320Hint(), true},
		{"unpinned-fresh", "", camera.DeviceHint{}, false},
		{"model-without-firmware", "", camera.DeviceHint{Manufacturer: "TP-Link", Model: "EasyCam C320", Hardware: "1.0"}, false},
		{"unknown-pin", "easycam-c320-hw1-known-v1", c320Hint(), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newActivationFixture(t)
			d, lease := testDriver(f), initialLease(true)
			defer lease.Close()
			d.CompatibilityProfile = tc.profile
			err := d.Activate(t.Context(), tc.hint, lease)
			if !tc.allowed {
				if !errors.Is(err, camera.ErrManualActivation) || f.writes != 0 {
					t.Fatalf("unselected activation: %v writes=%d", err, f.writes)
				}
				return
			}
			if err != nil || f.writes != 1 {
				t.Fatalf("first-password protocol failed: %v writes=%d", err, f.writes)
			}
			if err := d.Activate(t.Context(), tc.hint, lease); err != nil || f.writes != 1 {
				t.Fatalf("initialized account was rewritten: %v", err)
			}
		})
	}
}

// A pin admits its own model alone, in both directions.
func TestC320AndC420PinsDoNotCoverEachOther(t *testing.T) {
	for _, tc := range []struct {
		name, profile string
		hint          camera.DeviceHint
		allowed       bool
	}{
		{"c320-exact", ProfileC320V120, c320Hint(), true},
		{"c320-unpinned", "", c320Hint(), true},
		{"c320-under-shared-c420", ProfileC420Known, c320Hint(), false},
		{"c320-under-c420-v120", ProfileC420V120, c320Hint(), false},
		{"c420-v120-under-c320", ProfileC320V120, v120Hint(), false},
		{"c420-v122-under-c320", ProfileC320V120, testHint(), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newC320Fixture(t)
			d, lease := f.driver(), f.lease()
			defer lease.Close()
			d.CompatibilityProfile = tc.profile
			p, err := d.PlanInitialization(t.Context(), tc.hint, lease, camera.DeviceSettings{PowerLineFrequency: 60})
			if tc.allowed {
				if err != nil || p.Before.PowerLineFrequency != 50 || p.Revision != frequencyPlanRevisionC320 {
					t.Fatalf("qualified profile was denied: %+v %v", p, err)
				}
				return
			}
			if !errors.Is(err, camera.ErrUnsupported) || f.webCalls != 0 {
				t.Fatalf("model boundary was bypassed: %v web calls=%d", err, f.webCalls)
			}
		})
	}
}

func TestC320FrequencyPermitsThirtyFPS(t *testing.T) {
	f := newC320Fixture(t)
	d, lease := f.driver(), f.lease()
	defer lease.Close()
	d.CompatibilityProfile = ProfileC320V120
	h := c320Hint()
	h.Endpoints = []camera.Endpoint{{URL: f.server.URL + "/onvif/device_service"}}
	i, err := d.Inspect(t.Context(), h, lease)
	if err != nil {
		t.Fatal(err)
	}
	if got := i.Current.Profiles[0].Evidence; got[len(got)-1].Source != "tplink/c320/media2-preferred" {
		t.Fatalf("compatibility provenance: %+v", got)
	}
	desired := camera.DesiredState{ProfileToken: "main", Codec: "h264", Width: 1920, Height: 1080, FPS: 30}
	if _, err := d.Plan(t.Context(), i, desired); !errors.Is(err, camera.ErrUnsupported) {
		t.Fatalf("factory frequency admitted 30fps: %v", err)
	}
	p, err := d.PlanInitialization(t.Context(), h, lease, camera.DeviceSettings{PowerLineFrequency: 60})
	if err != nil || f.writes != 0 {
		t.Fatalf("read-only plan: %v writes=%d", err, f.writes)
	}
	// A plan journaled for the other model is not this camera's.
	foreign := p
	foreign.Revision = frequencyPlanRevision
	if _, err := d.ApplyInitialization(t.Context(), h, lease, foreign); !errors.Is(err, camera.ErrConflict) || f.writes != 0 {
		t.Fatalf("C420 plan applied to a C320: %v", err)
	}
	for range 2 { // the second finds 60 Hz and writes nothing
		if s, err := d.ApplyInitialization(t.Context(), h, lease, p); err != nil || s.PowerLineFrequency != 60 || f.writes != 1 {
			t.Fatalf("frequency: %+v %v writes=%d", s, err, f.writes)
		}
	}
	if i, err = d.Inspect(t.Context(), h, lease); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Plan(t.Context(), i, desired); err != nil {
		t.Fatalf("fresh 60Hz options did not permit 30fps: %v", err)
	}
	if f.unexpected != 0 || f.logins != f.logouts {
		t.Fatalf("unexpected=%d logins=%d logouts=%d", f.unexpected, f.logins, f.logouts)
	}
}

// The encoder state and the write are those of the two units (PROTOCOL.md).
func TestC320SmartCodecOff(t *testing.T) {
	for name, settings := range map[string]camera.DeviceSettings{
		"smart codec":               {SmartCodec: "off"},
		"smart codec and frequency": {SmartCodec: "off", PowerLineFrequency: 60},
	} {
		t.Run(name, func(t *testing.T) {
			f := newSmartCodecFixture(t)
			f.base.model, f.base.firmware, f.base.challengeCode = c320Hint().Model, c320Hint().Firmware, -40407
			f.video.FrameRate, f.extraField = "65566", true
			d, lease := f.base.driver(), f.base.lease()
			defer lease.Close()
			d.CompatibilityProfile = ProfileC320V120
			p, err := d.PlanInitialization(t.Context(), c320Hint(), lease, settings)
			if err != nil || p.Before.SmartCodec != "on" || p.Revision != smartCodecPlanRevisionC320 || f.writes != 0 || f.base.writes != 0 {
				t.Fatalf("read-only plan: %+v %v writes=%d", p, err, f.writes)
			}
			// A plan journaled for the other model is not this camera's, nor
			// this one the C420's.
			foreign := p
			foreign.Revision = smartCodecPlanRevision
			if _, err := d.ApplyInitialization(t.Context(), c320Hint(), lease, foreign); !errors.Is(err, camera.ErrConflict) || f.writes != 0 {
				t.Fatalf("C420 plan applied to a C320: %v", err)
			}
			if _, err := f.base.driver().ApplyInitialization(t.Context(), testHint(), lease, p); !errors.Is(err, camera.ErrConflict) || f.writes != 0 {
				t.Fatalf("C320 plan applied to a C420: %v", err)
			}
			for range 2 { // the second finds it off and writes nothing
				got, err := d.ApplyInitialization(t.Context(), c320Hint(), lease, p)
				if err != nil || got != settings || f.writes != 1 {
					t.Fatalf("smart codec: %+v %v writes=%d", got, err, f.writes)
				}
			}
			var sent map[string]any
			raw, _ := json.Marshal(f.setBodies[0])
			_ = json.Unmarshal(raw, &sent)
			want := map[string]any{"encode_type": "H264", "resolution": "1920*1080", "frame_rate": "65566", "quality": "3", "bitrate_type": "vbr", "bitrate": 4096.0, "smart_codec": "off"}
			if !reflect.DeepEqual(sent, want) {
				t.Fatalf("write is not the one the 1.2.0 UI sends: %s", raw)
			}
			if f.base.unexpected != 0 || f.base.logins != f.base.logouts {
				t.Fatalf("unexpected=%d logins=%d logouts=%d", f.base.unexpected, f.base.logins, f.base.logouts)
			}
		})
	}
}

func TestC320UnqualifiedFeaturesDoNotContactTheCamera(t *testing.T) {
	f := newC320Fixture(t)
	d, lease := f.driver(), f.lease()
	defer lease.Close()
	d.CompatibilityProfile = ProfileC320V120
	if err := d.UpgradeFirmware(t.Context(), c320Hint(), lease, camera.FirmwareFile{Name: "fw.bin", Data: []byte("image")}); !errors.Is(err, camera.ErrUnsupported) {
		t.Errorf("firmware upgrade: %v", err)
	}
	if f.webCalls != 0 {
		t.Fatalf("unqualified features made %d web calls", f.webCalls)
	}

	c := cameratest.ServeONVIFWithOptions(t, camera.MediaProfile{Codec: "h264", Width: 1920, Height: 1080, FPS: 25, StreamURI: "rtsp://127.0.0.1/main"}, cameratest.ONVIFOptions{Identity: cameratest.CameraIdentity{Model: c320Hint().Model, Firmware: c320Hint().Firmware}})
	d = NewDriver(d.ONVIF, c.WebURL)
	d.TimeServer = func(_ context.Context, _ camera.DeviceHint, _ string) (netip.Addr, error) {
		return netip.MustParseAddr("192.0.2.1"), nil
	}
	if _, err := d.PlanInitialization(t.Context(), c.Hint("c320"), lease, camera.DeviceSettings{TimeSync: kst}); !errors.Is(err, camera.ErrUnsupported) || len(c.Calls()) != 0 {
		t.Errorf("time sync: %v calls=%v", err, c.Calls())
	}
}
