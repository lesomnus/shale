package cameraworker

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"log/slog"
	"net"
	"sync"
	"syscall"
	"time"

	"github.com/lesomnus/shale/camera"
	"github.com/lesomnus/shale/camera/tlsidentity"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// stepDelayCap is the longest a failing step waits before it is tried again.
	stepDelayCap = time.Hour
	// stepForgetAfter drops what is remembered of a device no scan has seen.
	stepForgetAfter = 24 * time.Hour
	// maxStepDevices bounds the devices whose failing steps are remembered.
	maxStepDevices = 4096
)

// The kinds a failed step is said to be, from a fixed list: a word the worker
// derives from the error without printing anything of it.
const (
	kindRefused      = "refused"
	kindTimeout      = "timeout"
	kindTLS          = "tls"
	kindNotFactory   = "not_factory"
	kindUnsupported  = "unsupported"
	kindForbidden    = "forbidden"
	kindControlPlane = "control_plane"
	kindOther        = "other"
)

// failureKind says what kind of failure err is. It reads only sentinels and
// types, never the error's text.
func failureKind(err error) string {
	var netErr net.Error
	var recordErr tls.RecordHeaderError
	var alertErr tls.AlertError
	var verifyErr *tls.CertificateVerificationError
	var unknownAuthority x509.UnknownAuthorityError
	var invalidCert x509.CertificateInvalidError
	var hostnameErr x509.HostnameError
	switch {
	case errors.Is(err, camera.ErrManualActivation):
		return kindNotFactory
	case errors.Is(err, camera.ErrUnsupported):
		return kindUnsupported
	case errors.Is(err, camera.ErrForbidden), errors.Is(err, camera.ErrInvalid):
		return kindForbidden
	case errors.Is(err, tlsidentity.ErrRefused), errors.Is(err, syscall.ECONNREFUSED), errors.Is(err, syscall.EHOSTUNREACH), errors.Is(err, syscall.ENETUNREACH):
		return kindRefused
	case errors.Is(err, tlsidentity.ErrTimeout), errors.Is(err, context.DeadlineExceeded), errors.As(err, &netErr) && netErr.Timeout():
		return kindTimeout
	case errors.Is(err, tlsidentity.ErrHandshake), errors.As(err, &recordErr), errors.As(err, &alertErr), errors.As(err, &verifyErr), errors.As(err, &unknownAuthority), errors.As(err, &invalidCert), errors.As(err, &hostnameErr):
		return kindTLS
	}
	if _, ok := status.FromError(err); ok && err != nil {
		return kindControlPlane
	}
	return kindOther
}

type stepState struct {
	ask   string        // what the control plane asked, which a new ask replaces
	kind  string        // the kind of the last failure
	delay time.Duration // the last delay
	next  time.Time     // not tried before
}

type stepDevice struct {
	seen  time.Time
	steps map[string]*stepState
}

// stepMemory remembers, per device and step, when a step that failed may be
// tried again. It is in memory only: a restart tries every step again.
type stepMemory struct {
	mu      sync.Mutex
	devices map[string]*stepDevice
}

// seen records that a scan saw the device.
func (m *stepMemory) seen(device string, now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if d, ok := m.devices[device]; ok {
		d.seen = now
	}
}

// forget drops every device no scan has seen for a day.
func (m *stepMemory) forget(now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, d := range m.devices {
		if now.Sub(d.seen) >= stepForgetAfter {
			delete(m.devices, id)
		}
	}
}

// due says whether the step may run for this ask now. An ask other than the
// one that failed forgets the failure.
func (m *stepMemory) due(device, step, ask string, now time.Time) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.devices[device]
	if !ok {
		return true
	}
	s, ok := d.steps[step]
	if !ok {
		return true
	}
	if s.ask != ask {
		delete(d.steps, step)
		return true
	}
	return !now.Before(s.next)
}

// failed records a failure and answers whether it is worth a warning (the
// first, or of another kind than the last), the delay before the next try,
// and how many devices wait on this step.
func (m *stepMemory) failed(device, step, ask, kind string, now time.Time, first time.Duration) (warn bool, delay time.Duration, waiting int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.devices == nil {
		m.devices = make(map[string]*stepDevice)
	}
	d, ok := m.devices[device]
	if !ok {
		if len(m.devices) >= maxStepDevices {
			oldest := ""
			for id, v := range m.devices {
				if oldest == "" || v.seen.Before(m.devices[oldest].seen) {
					oldest = id
				}
			}
			delete(m.devices, oldest)
		}
		d = &stepDevice{steps: make(map[string]*stepState)}
		m.devices[device] = d
	}
	d.seen = now
	s, ok := d.steps[step]
	if !ok || s.ask != ask {
		s = &stepState{ask: ask, kind: kind, delay: max(first, time.Second)}
		d.steps[step] = s
		warn = true
	} else {
		warn = s.kind != kind
		s.kind = kind
		s.delay = min(2*s.delay, stepDelayCap)
	}
	s.next = now.Add(s.delay)
	for _, v := range m.devices {
		if _, ok := v.steps[step]; ok {
			waiting++
		}
	}
	return warn, s.delay, waiting
}

// succeeded forgets the step's failures and says whether there were any.
func (m *stepMemory) succeeded(device, step string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.devices[device]
	if !ok {
		return false
	}
	_, failed := d.steps[step]
	delete(d.steps, step)
	if len(d.steps) == 0 {
		delete(m.devices, device)
	}
	return failed
}

// errStepIdle is a step's answer when it had nothing to do this time; it is
// neither a success nor a failure.
var errStepIdle = errors.New("camera worker step had nothing to do")

// runStep runs one of a device's discovery steps unless an earlier failure of
// the same ask makes it wait. An empty ask means nothing is asked: the step
// does not run. What is logged is the step, the codes and the kind, never the
// device, its endpoint or the error's text.
func (w *Worker) runStep(ctx context.Context, device, step, ask string, run func() error) {
	if ask == "" || ctx.Err() != nil {
		return
	}
	now := w.now()
	if device != "" && !w.steps.due(device, step, ask, now) {
		return
	}
	err := run()
	if errors.Is(err, errStepIdle) || ctx.Err() != nil {
		return
	}
	if err == nil {
		if device != "" && w.steps.succeeded(device, step) {
			w.cfg.Log.Info("camera worker step succeeded for a device after failing", "phase", step)
		}
		return
	}
	code := status.Code(err)
	if errors.Is(err, context.DeadlineExceeded) {
		code = codes.DeadlineExceeded
	}
	kind := failureKind(err)
	if device == "" {
		w.cfg.Log.Warn("camera worker step failed for a device; trying again later", "phase", step, "code", code.String(), "kind", kind)
		return
	}
	warn, delay, waiting := w.steps.failed(device, step, ask, kind, now, w.cfg.DiscoveryInterval)
	level := slog.LevelDebug
	if warn {
		level = slog.LevelWarn
	}
	w.cfg.Log.Log(ctx, level, "camera worker step failed for a device; trying again later", "phase", step, "code", code.String(), "kind", kind, "next", delay.String(), "devices", waiting)
}

func (w *Worker) now() time.Time {
	if w.clock != nil {
		return w.clock()
	}
	return time.Now()
}
