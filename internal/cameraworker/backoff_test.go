package cameraworker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/lesomnus/payday/pdid"
	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/camera"
	"github.com/lesomnus/shale/camera/tlsidentity"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type stepPolicyClient struct {
	api.CameraPolicyServiceClient
	observe func(*api.CameraPolicyObserveRequest) *api.CameraPolicyObserveResponse
	trusted map[string]int
	clocks  map[string]int
}

func (c *stepPolicyClient) Observe(_ context.Context, r *api.CameraPolicyObserveRequest, _ ...grpc.CallOption) (*api.CameraPolicyObserveResponse, error) {
	return c.observe(r), nil
}

func (c *stepPolicyClient) TrustFactoryTLS(_ context.Context, r *api.CameraPolicyTrustFactoryTLSRequest, _ ...grpc.CallOption) (*api.CameraPolicyObserveResponse, error) {
	c.trusted[cameraID(r.GetPlan().GetDeviceId())]++
	return &api.CameraPolicyObserveResponse{}, nil
}

func (c *stepPolicyClient) ObserveClock(_ context.Context, r *api.CameraPolicyObserveClockRequest, _ ...grpc.CallOption) (*api.CameraDevice, error) {
	c.clocks[cameraID(r.GetDevice().GetId())]++
	return nil, nil
}

type stepLog struct {
	Level   string `json:"level"`
	Msg     string `json:"msg"`
	Phase   string `json:"phase"`
	Code    string `json:"code"`
	Kind    string `json:"kind"`
	Next    string `json:"next"`
	Devices int    `json:"devices"`
}

func stepLogs(t *testing.T, logs *bytes.Buffer) []stepLog {
	t.Helper()
	var out []stepLog
	for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		if line == "" {
			continue
		}
		var v stepLog
		require.NoError(t, json.Unmarshal([]byte(line), &v))
		out = append(out, v)
	}
	logs.Reset()
	return out
}

// A switch on the camera network: the CP plans a factory TLS probe for it at
// every observation, and nothing listens on its port 443.
const switchSecret = "dial tcp 192.168.250.20:443: connect: connection refused; switch-serial-0001"

func TestDiscoveryStepThatFailsWaitsLongerEachTimeAndIsSaidOnce(t *testing.T) {
	w, assigned, camObserved := factoryObservationFixture(t)
	var logs bytes.Buffer
	w.cfg.Log = slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	w.cfg.DiscoveryInterval = time.Minute
	w.cfg.ClockInterval = time.Minute
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	w.clock = func() time.Time { return now }

	n := assigned.GetNetwork()
	camera0 := camObserved.GetDevice()
	switchObserved := proto.Clone(camObserved).(*api.CameraPolicyObserveResponse)
	sw := switchObserved.GetDevice()
	sw.SetId(pdid.New(27).Bytes())
	sw.SetEndpoints([]*api.CameraObservedEndpoint{api.CameraObservedEndpoint_builder{Uri: "http://192.168.250.20:2020/onvif"}.Build()})
	switchObserved.GetFactoryTlsPlan().SetDeviceId(sw.GetId())
	switchObserved.GetFactoryTlsPlan().SetEndpoint("https://192.168.250.20:443")
	sw.GetFactoryTls().SetPlan(switchObserved.GetFactoryTlsPlan())
	cameraID0, switchID := cameraID(camera0.GetId()), cameraID(sw.GetId())

	workers := discoveryWorkerClient{poll: func(context.Context, *api.CameraWorkerPollRequest) (*api.CameraWorkerPollResponse, error) {
		return api.CameraWorkerPollResponse_builder{Assignments: []*api.CameraWorkerAssignment{assigned}}.Build(), nil
	}}
	w.cfg.Discoverer = discovererFunc(func(_ context.Context, scope camera.DiscoveryScope) ([]camera.Observation, error) {
		cam := observation(scope.ID, n.GetSeeds()[0])
		other := observation(scope.ID, "http://192.168.250.20:2020/onvif")
		other.Device.CandidateID, other.Device.DiscoveryID = "switch", "urn:uuid:2b8f7c0e-5a4d-4c1e-9f00-000000000001"
		return []camera.Observation{cam, other}, nil
	})
	observes := 0
	policies := &stepPolicyClient{trusted: map[string]int{}, clocks: map[string]int{}, observe: func(r *api.CameraPolicyObserveRequest) *api.CameraPolicyObserveResponse {
		observes++
		// Each observation brings a plan of its own, as the CP's do.
		v := camObserved
		if strings.HasSuffix(r.GetDiscoveryId(), "000000000001") {
			v = switchObserved
		}
		v = proto.Clone(v).(*api.CameraPolicyObserveResponse)
		v.GetFactoryTlsPlan().SetOperationKey(fmt.Sprintf("plan-%d", observes))
		v.GetDevice().GetFactoryTls().SetPlan(v.GetFactoryTlsPlan())
		return v
	}}
	var probed []int
	scan := 0
	w.factoryProbe = func(_ context.Context, p *api.CameraFactoryTLSPlan) (string, error) {
		if cameraID(p.GetDeviceId()) == switchID {
			probed = append(probed, scan)
			return "", errors.Join(tlsidentity.ErrObservation, tlsidentity.ErrRefused, errors.New(switchSecret))
		}
		return "sha256:" + strings.Repeat("a", 64), nil
	}
	var clocked []int
	w.cfg.Clocks = clockReaderFunc(func(_ context.Context, _ camera.DiscoveryScope, h camera.DeviceHint) (camera.DeviceClock, error) {
		if string(h.ID) == switchID {
			clocked = append(clocked, scan)
			return camera.DeviceClock{}, errors.New(switchSecret)
		}
		return camera.DeviceClock{UTC: time.Now(), ObservedAt: time.Now()}, nil
	})

	var all []stepLog
	for scan = 1; scan <= 250; scan++ {
		w.discoverAssigned(t.Context(), workers, policies)
		all = append(all, stepLogs(t, &logs)...)
		now = now.Add(time.Minute)
	}
	require.Equal(t, 500, observes, "Observe is called for both devices at every scan")
	want := []int{1, 2, 4, 8, 16, 32, 64, 124, 184, 244}
	require.Equal(t, want, probed, "doubling from one scan, then once an hour")
	require.Equal(t, want, clocked)
	require.Equal(t, 250, policies.trusted[cameraID0], "the camera is not held up by the switch")
	require.Equal(t, 250, policies.clocks[cameraID0])
	require.Zero(t, policies.trusted[switchID])

	warns := map[string]int{}
	for _, l := range all {
		require.Equal(t, "camera worker step failed for a device; trying again later", l.Msg)
		require.Equal(t, 1, l.Devices, "one device waits on the step")
		want := kindOther // the clock's error is a bare one: its text is not read
		if l.Phase == "factory_tls" {
			want = kindRefused
		}
		require.Equal(t, want, l.Kind)
		if l.Level == "WARN" {
			warns[l.Phase]++
		} else {
			require.Equal(t, "DEBUG", l.Level)
		}
	}
	require.Equal(t, map[string]int{"factory_tls": 1, "clock": 1}, warns)
	require.Len(t, all, 2*len(want))
	require.Equal(t, "1m0s", all[0].Next)
	require.Equal(t, "1h0m0s", all[len(all)-1].Next)

	for _, l := range all {
		raw, _ := json.Marshal(l)
		for _, private := range []string{"192.168.250", "switch-serial", "connection refused", switchID, cameraID0} {
			require.NotContains(t, string(raw), private)
		}
	}
}

func TestDiscoveryStepSaysAnotherKindSuccessAndANewAsk(t *testing.T) {
	w, _, _ := discoveryFixture(t)
	var logs bytes.Buffer
	w.cfg.Log = slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	w.cfg.DiscoveryInterval = time.Minute
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	w.clock = func() time.Time { return now }
	device := cameraID(pdid.New(27).Bytes())
	refused := errors.Join(tlsidentity.ErrObservation, tlsidentity.ErrRefused)
	handshake := errors.Join(tlsidentity.ErrObservation, tlsidentity.ErrHandshake)
	runs := 0
	step := func(ask string, err error) []stepLog {
		w.runStep(t.Context(), device, "factory_tls", ask, func() error { runs++; return err })
		now = now.Add(time.Minute)
		return stepLogs(t, &logs)
	}

	l := step("a", refused)
	require.Len(t, l, 1)
	require.Equal(t, "WARN", l[0].Level)
	require.Equal(t, kindRefused, l[0].Kind)
	require.Equal(t, "Unknown", l[0].Code)
	l = step("a", handshake)
	require.Equal(t, "WARN", l[0].Level, "another kind is said again")
	require.Equal(t, kindTLS, l[0].Kind)
	require.Equal(t, "2m0s", l[0].Next)
	require.Empty(t, step("a", nil), "waiting")
	l = step("a", handshake)
	require.Equal(t, "DEBUG", l[0].Level)
	require.Equal(t, 3, runs)

	// Another ask of the CP forgets the delay: it runs at once.
	l = step("b", refused)
	require.Equal(t, 4, runs)
	require.Equal(t, "WARN", l[0].Level)
	require.Equal(t, "1m0s", l[0].Next)

	// A success after failures is said once and forgets them.
	l = step("b", nil)
	require.Equal(t, 5, runs)
	require.Len(t, l, 1)
	require.Equal(t, "INFO", l[0].Level)
	require.Equal(t, "factory_tls", l[0].Phase)
	require.Empty(t, step("b", nil))
	l = step("b", refused)
	require.Equal(t, "WARN", l[0].Level)
	require.Equal(t, "1m0s", l[0].Next)

	// Nothing asked, or nothing done, is neither.
	runs = 0
	require.Empty(t, step("", refused))
	require.Zero(t, runs)
	now = now.Add(time.Hour)
	require.Empty(t, step("b", errStepIdle))
	l = step("b", status.Error(codes.PermissionDenied, "switch-serial-0001"))
	require.Equal(t, "2m0s", l[0].Next, "a step with nothing to do neither forgets nor counts")
	require.Equal(t, "WARN", l[0].Level)
	require.Equal(t, kindControlPlane, l[0].Kind)
	require.Equal(t, "PermissionDenied", l[0].Code)
}

func TestStepMemoryForgetsADeviceNotSeenForADayAndIsBounded(t *testing.T) {
	var m stepMemory
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	m.failed("gone", "clock", "a", kindRefused, now, time.Minute)
	m.failed("here", "clock", "a", kindRefused, now, time.Minute)
	m.seen("here", now.Add(23*time.Hour))
	m.forget(now.Add(24 * time.Hour))
	require.NotContains(t, m.devices, "gone")
	require.Contains(t, m.devices, "here")
	require.True(t, m.due("gone", "clock", "a", now.Add(24*time.Hour)))
	warn, _, _ := m.failed("gone", "clock", "a", kindRefused, now.Add(24*time.Hour), time.Minute)
	require.True(t, warn, "a forgotten device is said again")

	m = stepMemory{}
	for i := range maxStepDevices + 10 {
		m.failed(fmt.Sprint(i), "clock", "a", kindRefused, now.Add(time.Duration(i)), time.Minute)
	}
	require.Len(t, m.devices, maxStepDevices)
	require.NotContains(t, m.devices, "0", "the device seen longest ago is dropped first")
}

func TestFailureKindIsToldWithoutTheErrorsText(t *testing.T) {
	closed, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	refusedAt := "https://" + closed.Addr().String()
	require.NoError(t, closed.Close())
	_, refused := tlsidentity.Observe(t.Context(), refusedAt)

	plain, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer plain.Close()
	go func() {
		for {
			c, err := plain.Accept()
			if err != nil {
				return
			}
			_, _ = c.Write([]byte("HTTP/1.0 400 Bad Request\r\n\r\n"))
			_ = c.Close()
		}
	}()
	_, handshake := tlsidentity.Observe(t.Context(), "https://"+plain.Addr().String())

	for _, tc := range []struct {
		err  error
		want string
	}{
		{refused, kindRefused},
		{handshake, kindTLS},
		{errors.Join(tlsidentity.ErrObservation, context.DeadlineExceeded), kindTimeout},
		{&net.OpError{Op: "read", Err: timeoutError{}}, kindTimeout},
		{fmt.Errorf("probe: %w", camera.ErrManualActivation), kindNotFactory},
		{camera.ErrUnsupported, kindUnsupported},
		{camera.ErrForbidden, kindForbidden},
		{camera.ErrInvalid, kindForbidden},
		{status.Error(codes.FailedPrecondition, "plan expired"), kindControlPlane},
		{errors.New("connection refused"), kindOther},
		{tlsidentity.ErrObservation, kindOther},
	} {
		require.Equal(t, tc.want, failureKind(tc.err), "%v", tc.err)
	}
	for _, err := range []error{refused, handshake} {
		require.ErrorIs(t, err, tlsidentity.ErrObservation)
		require.NotContains(t, err.Error(), "127.0.0.1")
	}
}

type timeoutError struct{}

func (timeoutError) Error() string   { return "i/o timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }
