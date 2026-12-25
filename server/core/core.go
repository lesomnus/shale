// Package core is what the Control Plane writes by hand: the operations that
// mean something (§35.4, §35.5), stacked as one layer over the generated
// servers so that every write it makes is on the trail, behind the wall, and
// published to watchers like any other.
//
// The layer answers the custom RPCs of every entity and adds rules to a few
// generated ones (a Source gets its ordinal, a Set copies its site onto its
// members). Everything else goes straight through.
package core

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/grpc"

	"github.com/protobuf-orm/ent/dialect"
	"github.com/protobuf-orm/protoc-gen-orm-ent/runtime/enttx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/lesomnus/payday/frame"
	"github.com/lesomnus/payday/gate"
	"github.com/lesomnus/payday/pdid"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/cameracredential"
	"github.com/lesomnus/shale/internal/ent"
	"github.com/lesomnus/shale/internal/identity"
	"github.com/lesomnus/shale/internal/pki"
	"github.com/lesomnus/shale/server/bare"
)

// Domains of the entities, as declared in the schema (§35.3). They are read
// off identifiers to tell what kind of actor is calling.
const (
	DomTenant                  pdid.Domain = 1
	DomHolder                  pdid.Domain = 2
	DomSet                     pdid.Domain = 7
	DomSource                  pdid.Domain = 8
	DomLamina                  pdid.Domain = 9
	DomAttempt                 pdid.Domain = 10
	DomNode                    pdid.Domain = 12
	DomDevice                  pdid.Domain = 13
	DomSink                    pdid.Domain = 14
	DomSigningKey              pdid.Domain = 15
	DomPlacementPolicy         pdid.Domain = 16
	DomUploadPolicy            pdid.Domain = 18
	DomSite                    pdid.Domain = 19
	DomSiteMember              pdid.Domain = 20
	DomAddressPolicy           pdid.Domain = 21
	DomProducer                pdid.Domain = 22
	DomReader                  pdid.Domain = 23
	DomRelay                   pdid.Domain = 24
	DomDelegation              pdid.Domain = 25
	DomCameraNetwork           pdid.Domain = 26
	DomCameraDevice            pdid.Domain = 27
	DomCameraAssignment        pdid.Domain = 28
	DomCameraBinding           pdid.Domain = 29
	DomCameraJob               pdid.Domain = 30
	DomCameraWorker            pdid.Domain = 31
	DomCameraPreset            pdid.Domain = 40
	DomCameraPolicy            pdid.Domain = 41
	DomCameraCredential        pdid.Domain = 32
	DomCameraCredentialVersion pdid.Domain = 33
	DomSatellite               pdid.Domain = 43
	DomReach                   pdid.Domain = 44
)

// Deps is what the layer needs besides the servers below it.
type Deps struct {
	// Credentials binds the central credential Store to the current transaction.
	// A nil factory fails closed; it never selects a local file/default password.
	Credentials cameracredential.StoreFactory
	// Ent is the client the layer reads with where the generated List cannot
	// say what it needs (a time range, an open attempt). Every such read
	// narrows by the caller's tenant itself.
	Ent *ent.Client
	// Drv is what a transaction is begun on.
	Drv dialect.Driver
	// Own is the server with no wall, for work outside any tenant: a host
	// joining, an event a node pushes about a row it cannot see.
	Own api.Server
	// Keys signs tokens.
	Keys *Keys
	// Kek answers the KEK, which seals what the CP keeps of an operator's
	// secrets, such as a `dns` address policy's TSIG secret (§34.10). Nil,
	// or nil answered, before `shale init` made one.
	Kek func() Kek
	// ExportURL is the optional native MP4 download endpoint on the tenant
	// HTTP listener. An empty result (or nil) disables issuing or redeeming
	// capabilities. A relative path is served by that listener; a deployment
	// behind a proxy can configure its absolute public URL.
	ExportURL func() string
	// CA is the CA `shale init` wrote into the state directory. It issues
	// host certificates until the first rollover; from then on the stored
	// CA set does (Authorities, §33.5). Nil on a deployment with external
	// certificates only, where adoption cannot issue any.
	CA *pki.CA
	// CaRolloverBefore and CaSettle are the clocks of a CA rollover
	// (§33.5): how long before the active CA expires one begins, and the
	// least time each of its steps lasts. Zero is §36.1's default.
	CaRolloverBefore time.Duration
	CaSettle         time.Duration
	// Resolve turns a node into the endpoints a caller dials (§34.10).
	Resolve Resolver
	// AutoAdopt says whether a join is adopted at once: `control.auto_adopt`
	// for every node, relay and satellite, which `shale serve all --dev`
	// turns on for the hosts in its own process (§34.7).
	AutoAdopt func(kind pdid.Domain, join *api.HostJoin, from string) bool
	// JoinLimits bound Join, which anybody may call (§33.4).
	JoinLimits JoinLimits
	joins      joins
	// ClusterTenant holds the cluster operators (§33.1).
	ClusterTenant pdid.Id
	// Readopt is "manual" or "auto" (§33.4).
	Readopt string
	// Dev is development mode: plaintext endpoints.
	Dev bool
	// DialNode opens a node's control API for the leader's directives
	// (§34.9): over mTLS with the CP's certificate, checking that the
	// peer's certificate names `id`. Nil where no directives run.
	DialNode func(ctx context.Context, addr string, id pdid.Id) (*grpc.ClientConn, error)
	// Identity is roster, where people and tenants are (§33.1); nil in a
	// test that has none.
	Identity *identity.Store
	// Operators is what roster grants, where it says what people may change
	// (`auth.operators`, §33.1); nil where it does not. Reads says that
	// what people read is granted too (`auth.operators.reads`).
	Operators Operators
	Reads     bool
	// Company says who is of the company, whom a COMPANY site shows its
	// cameras (§33.1); nil is nobody, as NoCompany.
	Company Company
	// Delegations proves an app and a person for viewing on the person's
	// behalf (§33.8); nil where nothing is configured for it.
	Delegations      Delegations
	DelegationConfig DelegationConfig
	// NodeDownAfter is how long a host may go unheard before it is down
	// (§27), and SinkAutoAdoptAfter how long its sinks wait before the node
	// that reports them takes them over (§28.3). Zero is §36.1's default.
	NodeDownAfter      time.Duration
	SinkAutoAdoptAfter time.Duration
	// RelayDownAfter is how long a relay may go unheard before it is down
	// and its producers are reassigned (§39.2): shorter than a node's,
	// since a relay holds nothing and a viewer waits on it. Zero is §36.1's
	// default.
	RelayDownAfter time.Duration
	// SatelliteDownAfter is how long a satellite may go unheard before it
	// is down and its producers are assigned another, or none (§41.2).
	// Zero is §36.1's default.
	SatelliteDownAfter time.Duration
	// AllocationTTL is `allocation_ttl` (§12.1) when set; zero derives it
	// from the set's link and the source's profile.
	AllocationTTL time.Duration
	// KeyRemembered is how long what roster said of a person's key is
	// believed (`auth.operators.ttl`): what EndKey says a stream opened
	// with the key may still run (§33.1). Zero is identity.OperatorsTtl.
	KeyRemembered time.Duration
	// Reaches is what the scope beside the wall holds a key that carries a
	// list of cameras to (§33.1): the lists, remembered no longer than
	// KeyRemembered and dropped when one is written. cmd/serve.go mounts
	// its scope; nil is a layer built without it (a test), where nothing
	// is remembered to drop.
	Reaches *Reaches
	// Recorder is what the servers below are told every write with, the
	// trail first (cmd/serve.go): a write this layer makes below the
	// generated servers -- a set placed in a site -- is told to it the same
	// way (Place). Nil records nothing, as a server built without one.
	Recorder bare.Recorder
	// Now is the clock; the core reads it through now, which cuts what it
	// says to what the database keeps.
	Now func() time.Time
	Log *slog.Logger
	// M are the instruments; made from a bare context when nil. Set before
	// the first call and not after.
	M           *Metrics
	metricsOnce sync.Once
	// PrepareCameraEnrollment injects central credential preparation into policy
	// decisions. It writes durable references on the supplied transaction before
	// job creation. Nil leaves observations waiting, with no activation job.
	// The concrete credential Store adapter is composed after both components
	// have landed; policy code never generates or retains camera passwords.
	PrepareCameraEnrollment func(context.Context, CameraEnrollmentPreparation) (CameraEnrollmentCredentials, error)

	pol policies

	// placeHeld, set by a test, runs inside Place's transaction once every
	// row is written and before it commits, so that a test can hold a move
	// open and allocate meanwhile.
	placeHeld func(context.Context)
	// publishHeld, set by a test, runs inside CameraJobService/Publish's
	// transaction once the Source is read and before it is patched.
	publishHeld func(context.Context)
	// negotiateHeld, set by a test, runs inside SetService/Negotiate's
	// transaction, for a set whose cameras Shale does not manage, once the
	// set and its sources are read and before any is patched.
	negotiateHeld func(context.Context)
	// joinHeld, set by a test, runs inside every kind of host's Join once
	// the host's row is read and before it is written, each time the poll
	// reads it.
	joinHeld func(context.Context)
	// lostHeld, set by a test, runs inside satelliteLost once the
	// satellite's PENDING laminae are read and before any is written.
	lostHeld func(context.Context)
	// abandonHeld, set by a test, runs inside the leader's jobs once the
	// expired attempts are read and before any is abandoned.
	abandonHeld func(context.Context)
	// eventTried, set by a test, runs inside each transaction a node's
	// event is applied in, before it is applied: an error it answers
	// fails that transaction.
	eventTried func(context.Context, *api.Event) error
	// gcHeld, set by a test, runs inside ProposeGc's transaction once the
	// candidates' laminae are held and before any is written.
	gcHeld func(context.Context)
	// rescheduleRead, set by a test, runs in Reschedule once a page of
	// laminae is read and before the transaction that changes them.
	rescheduleRead func(context.Context)
	// datesTold, set by a test, runs in the directives once a node was told
	// a page of dates and before the rows say so.
	datesTold func(context.Context)
	// eraseRead, set by a test, runs in the leader's jobs once a lamina to
	// remove is read and before it is.
	eraseRead func(context.Context)
	// failureHeld, set by a test, runs inside ReportFailure's transaction
	// once the first of the lamina's open attempts is written.
	failureHeld func(context.Context)
	// acceptRead, set by a test, runs in Satellite.Accept once the lamina is
	// read and before the transaction that writes it.
	acceptRead func(context.Context)
	// locateHeld, set by a test, runs inside Device.Locate once the device
	// is read and before it is written.
	locateHeld func(context.Context)

	// cas is the CA set as this process read it (§33.5).
	casOnce sync.Once
	cas     *Authorities

	// reports caps what one producer may add to one node's score per day
	// (§27); per process, which is enough for a cap.
	reportsMu sync.Mutex
	reports   map[[2]pdid.Id][]time.Time

	// forecast remembers, per sink and epoch, whether the capacity forecast
	// let the sink in (§11.1), so a sink at the margin does not flap.
	forecastMu sync.Mutex
	forecast   map[forecastKey]bool
	// readmitAt is when the forecast last had every sink out, so that
	// warning comes once a minute while it lasts, not once an allocation.
	readmitAt time.Time
}

type forecastKey struct {
	sink  pdid.Id
	epoch int64
}

// warnReadmit says whether the warning that the forecast excludes every
// sink is due (§11.1): the first time, then once a minute.
func (d *Deps) warnReadmit(now time.Time) bool {
	d.forecastMu.Lock()
	defer d.forecastMu.Unlock()
	if !d.readmitAt.IsZero() && now.Sub(d.readmitAt) < time.Minute {
		return false
	}
	d.readmitAt = now

	return true
}

// allowReport says whether a producer's report against a node still counts
// today (§27).
func (d *Deps) allowReport(node, producer pdid.Id, now time.Time) bool {
	d.reportsMu.Lock()
	defer d.reportsMu.Unlock()
	if d.reports == nil {
		d.reports = map[[2]pdid.Id][]time.Time{}
	}
	k := [2]pdid.Id{node, producer}
	var kept []time.Time
	for _, t := range d.reports[k] {
		if now.Sub(t) < 24*time.Hour {
			kept = append(kept, t)
		}
	}
	if len(kept) >= ProducerReportCap {
		d.reports[k] = kept
		return false
	}
	d.reports[k] = append(kept, now)

	return true
}

// now is the core's clock, in UTC and at the microsecond: what the
// clock (Now, else the wall's) says, cut to what PostgreSQL's timestamptz
// keeps and the generated store writes on every database. Everything the
// core stamps, compares and answers from it is then one value, and it is
// the value a read of the row gives again: an answer built from now
// beside a row just written agrees with the row. It carries no monotonic
// reading, so a span between two of its readings is the wall's.
func (d *Deps) now() time.Time {
	if d.Now != nil {
		return written(d.Now())
	}

	return written(time.Now())
}

// written is a time the core writes past the generated store, or answers
// as written, that comes from a request or an event rather than from now:
// in UTC and cut to the microsecond, as the generated store cuts what it
// is handed and the database keeps. It is also what a time from outside
// is cut to before it is compared for equality with a stored one.
func written(t time.Time) time.Time {
	return t.UTC().Truncate(time.Microsecond)
}

// nodeDownAfter is §27's `node_down_after`, which says when a Storage
// Node stops counting as alive.
func (d *Deps) nodeDownAfter() time.Duration {
	if d.NodeDownAfter > 0 {
		return d.NodeDownAfter
	}

	return DefaultNodeDownAfter
}

// relayDownAfter is §39.2's `relay_down_after`, which says when a relay
// stops counting as alive: its producers are reassigned and `Live` stops
// naming it.
func (d *Deps) relayDownAfter() time.Duration {
	if d.RelayDownAfter > 0 {
		return d.RelayDownAfter
	}

	return DefaultRelayDownAfter
}

// satelliteDownAfter is §41.2's `satellite_down_after`, which says when a
// satellite stops counting as alive: it is not assigned, and its producers
// are assigned another or none.
func (d *Deps) satelliteDownAfter() time.Duration {
	if d.SatelliteDownAfter > 0 {
		return d.SatelliteDownAfter
	}

	return DefaultSatelliteDownAfter
}

// allocationTTL is §12.1's `allocation_ttl`: the horizon, the segment,
// the abandon timeout and five minutes, unless the deployment set it.
func (d *Deps) allocationTTL(link *api.LinkProfile, prof *api.SegmentProfile) time.Duration {
	if d.AllocationTTL > 0 {
		return d.AllocationTTL
	}

	return time.Duration(link.GetAllocationHorizonSeconds())*time.Second +
		time.Duration(prof.GetDurationSeconds())*time.Second +
		time.Duration(link.GetAbandonTimeoutSeconds())*time.Second +
		5*time.Minute
}

// sinkAutoAdoptAfter is §28.3's `sink_auto_adopt_after`.
func (d *Deps) sinkAutoAdoptAfter() time.Duration {
	if d.SinkAutoAdoptAfter > 0 {
		return d.SinkAutoAdoptAfter
	}

	return DefaultSinkAutoAdoptAfter
}

func (d *Deps) log() *slog.Logger {
	if d.Log != nil {
		return d.Log
	}

	return slog.Default()
}

// Core is the layer.
type Core struct {
	api.Overlay
	d *Deps
	// Rebinding the server onto a transaction must also bind handwritten reads
	// and custom transactions. Keep shared policy caches/mutexes in the original Deps.
	boundDriver dialect.Driver
	boundDB     *ent.Client
	boundOwn    api.Server
}

// WithDeps is a Core with no server below it, for the few things a
// deployment asks the layer outside a request: verifying a password.
func (s Core) WithDeps(d *Deps) Core { return Core{d: d} }

// New stacks the layer over `next`.
func New(next api.Server, d *Deps) Core { return Core{Overlay: api.NewOverlay(next), d: d} }

// Build makes a builder of this layer so that it can be stacked.
func Build(d *Deps) api.Builder { return builder{d} }

type builder struct{ d *Deps }

func (b builder) Build(next api.Server) (api.Server, error) { return New(next, b.d), nil }

var (
	_ api.Server               = Core{}
	_ enttx.Binder[api.Server] = Core{}
)

// WithDriver answers with this stack running on `drv`. Every layer writes
// this and none can inherit it; see the server guide.
func (s Core) WithDriver(drv dialect.Driver) (api.Server, error) {
	next, err := enttx.Rebind(s.Next(), drv)
	if err != nil {
		return nil, err
	}

	var own api.Server
	if s.d.Own != nil {
		own, err = enttx.Rebind(s.d.Own, drv)
		if err != nil {
			return nil, err
		}
	}
	return Core{Overlay: api.NewOverlay(next), d: s.d, boundDriver: drv, boundDB: ent.NewClient(ent.Driver(drv)), boundOwn: own}, nil
}

func (s Core) driver() dialect.Driver {
	if s.boundDriver != nil {
		return s.boundDriver
	}
	return s.d.Drv
}

// tx runs `fn` with the stack below this layer rebound onto one transaction,
// so several writes land or fail together.
func (s Core) tx(ctx context.Context, fn func(ctx context.Context, next api.Server) error) error {
	// A composed core operation (camera Bind -> Source.Add) joins its caller's
	// transaction. Starting a pool transaction here would commit a child row
	// independently or deadlock SQLite while the parent still holds a lock.
	if bound, ok := ctx.Value(txKey{}).(txBound); ok {
		next, err := enttx.Rebind(s.Next(), bound.drv)
		if err != nil {
			return err
		}
		return fn(ctx, next)
	}
	drv, tx, err := dialect.BeginTx(ctx, s.driver())
	if err != nil {
		return err
	}

	next, err := enttx.Rebind(s.Next(), drv)
	if err != nil {
		tx.Rollback()
		return err
	}
	ctx, err = s.inTx(ctx, drv)
	if err != nil {
		tx.Rollback()
		return err
	}

	if err := fn(ctx, next); err != nil {
		tx.Rollback()
		return err
	}

	return tx.Commit()
}

// inTx is the context of a transaction: what is read through `ent` and
// `own` inside it reads through the transaction rather than the pool, so
// a read sees the writes before it and no second connection is taken. A
// database that lets one writer exclude every reader (SQLite's memdb, the
// sandbox's) would refuse the pool's read outright; the others would
// answer from before the transaction began.
func (s Core) inTx(ctx context.Context, drv dialect.Driver) (context.Context, error) {
	own, err := enttx.Rebind(s.d.Own, drv)
	if err != nil {
		return nil, err
	}

	return context.WithValue(ctx, txKey{}, txBound{ent: ent.NewClient(ent.Driver(drv)), own: own, drv: drv}), nil
}

type txKey struct{}

type txBound struct {
	ent *ent.Client
	own api.Server
	drv dialect.Driver
}

// ent is the rows, through the transaction the context is in, else the
// pool.
func (s Core) ent(ctx context.Context) *ent.Client {
	if v, ok := ctx.Value(txKey{}).(txBound); ok {
		return v.ent
	}

	if s.boundDB != nil {
		return s.boundDB
	}
	return s.d.Ent
}

// own is the server with no wall, through the transaction the context is
// in, else the pool.
func (s Core) own(ctx context.Context) api.Server {
	if v, ok := ctx.Value(txKey{}).(txBound); ok {
		return v.own
	}

	if s.boundOwn != nil {
		return s.boundOwn
	}
	return s.d.Own
}

// ownTx is the same over the server with no wall.
func (s Core) ownTx(ctx context.Context, fn func(ctx context.Context, own api.Server) error) error {
	if bound, ok := ctx.Value(txKey{}).(txBound); ok {
		return fn(ctx, bound.own)
	}
	drv, tx, err := dialect.BeginTx(ctx, s.driver())
	if err != nil {
		return err
	}

	own, err := enttx.Rebind(s.d.Own, drv)
	if err != nil {
		tx.Rollback()
		return err
	}
	ctx, err = s.inTx(ctx, drv)
	if err != nil {
		tx.Rollback()
		return err
	}

	if err := fn(ctx, own); err != nil {
		tx.Rollback()
		return err
	}

	return tx.Commit()
}

// actor is who is calling, refused when nobody vouched for the call.
func actor(ctx context.Context) (*frame.Frame, error) {
	return gate.Actor(ctx)
}

// kindOf is what kind of thing an identifier names.
func kindOf(id pdid.Id) pdid.Domain { return id.Domain() }

func tenantRef(id pdid.Id) *api.TenantRef {
	return api.TenantRef_builder{Id: id.Bytes()}.Build()
}

func idOf(b []byte) (pdid.Id, error) {
	id, err := pdid.From(b)
	if err != nil {
		return pdid.Nil, status.Errorf(codes.InvalidArgument, "identifier: %v", err)
	}

	return id, nil
}

func mustId(b []byte) pdid.Id {
	id, _ := pdid.From(b)

	return id
}

func invalid(field, msg string) error {
	return status.Errorf(codes.InvalidArgument, "%s: %s", field, msg)
}

// isZero says whether a value is its type's zero, which is how a nullable
// edge's key column reads when it is null.
func isZero[T comparable](v T) bool {
	var z T

	return v == z
}

// uuidsOf converts identifiers to the type ent's predicates take.
func uuidsOf[T any](ids []pdid.Id, conv func(pdid.Id) T) []T {
	out := make([]T, len(ids))
	for i, id := range ids {
		out[i] = conv(id)
	}

	return out
}

// aliasSuffix is the random tail of an identifier, since its head is the
// time it was minted and two rows minted in one minute share it.
func aliasSuffix(id pdid.Id) string {
	v := id.String()

	return v[len(v)-8:]
}

func failed(msg string, args ...any) error {
	return status.Errorf(codes.FailedPrecondition, msg, args...)
}
