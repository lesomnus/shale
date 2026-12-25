package core

import (
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/lesomnus/z"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/payday/pderr"
	"github.com/lesomnus/payday/pdid"
	"github.com/lesomnus/payday/slug"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/ent"
	"github.com/lesomnus/shale/internal/ent/node"
	"github.com/lesomnus/shale/internal/ent/producer"
	"github.com/lesomnus/shale/internal/ent/reader"
	"github.com/lesomnus/shale/internal/ent/relay"
	"github.com/lesomnus/shale/internal/ent/sitemember"
	"github.com/lesomnus/shale/internal/ent/tenant"
	"github.com/lesomnus/shale/internal/pki"
)

// Joining and adoption (§33.4), for the kinds of host; a satellite's are
// in satellite.go. A host calls
// Join without a credential until an operator adopts it; adoption issues
// its certificate; the next Join hands the certificate back.

// joinState is what a decision needs to know about the row a join found.
type joinState struct {
	id         pdid.Id
	state      api.HostState
	join       *api.HostJoin
	certSerial string
	// version is the row's date_updated as the poll read it, which every
	// write of the poll tests: read from the database, so it is the value
	// the database compares (a microsecond on PostgreSQL).
	version *timestamppb.Timestamp
}

// decision is what to do about a join.
type decision int

const (
	decCreate  decision = iota // no row: make a pending one
	decPending                 // a pending row: refresh its request
	decIssued                  // adopted, same key: hand the certificate back
	decRejoin                  // adopted, new key: pending again unless readopt is auto
)

func (s Core) decide(row *joinState, hj *api.HostJoin) decision {
	switch {
	case row == nil:
		return decCreate
	case row.state != api.HostState_HOST_STATE_ADOPTED:
		return decPending
	case row.join.GetKeyFingerprint() == hj.GetKeyFingerprint() && len(row.join.GetCertificate()) > 0:
		return decIssued
	case row.join.GetKeyFingerprint() != hj.GetKeyFingerprint() && certifiedKey(row.join.GetHeldCertificate()) == hj.GetKeyFingerprint():
		// Somebody else asks in its name; the certificate is its key's.
		return decIssued
	default:
		return decRejoin
	}
}

// validateJoin checks what every join must say.
func validateJoin(hj *api.HostJoin) error {
	if hj == nil {
		return invalid("host", "required")
	}
	if strings.TrimSpace(hj.GetHardwareId()) == "" {
		return invalid("host.hardware_id", "required")
	}
	// What a host says about itself lands in an alias, in rows and in
	// logs before anybody adopted it (§33.7): a short printable line.
	if id := hj.GetHardwareId(); len(id) > 128 || strings.ContainsFunc(id, unprintable) || strings.ContainsAny(id, " \t") {
		return invalid("host.hardware_id", "at most 128 printable characters, no whitespace")
	}
	if h := hj.GetHostname(); len(h) > 253 || strings.ContainsFunc(h, unprintable) {
		return invalid("host.hostname", "at most 253 printable characters")
	}
	if len(hj.GetCsr()) == 0 {
		return invalid("host.csr", "required")
	}
	key, err := csrKey(hj.GetCsr())
	if err != nil {
		return err
	}
	// An operator adopts a host by the fingerprint it prints in its log
	// (§33.4), so what the row shows is of the key the certificate will be
	// for, and not what whoever joins says it is.
	if hj.GetKeyFingerprint() != key[:23] { // As HostKey.Fingerprint shows it.
		return invalid("host.key_fingerprint", "not of the key in host.csr")
	}

	return nil
}

// joinRecord is the request as the row keeps it.
func (s Core) joinRecord(hj *api.HostJoin, from string, rejoin bool) *api.HostJoin {
	return api.HostJoin_builder{
		HardwareId:     strings.ToLower(strings.TrimSpace(hj.GetHardwareId())),
		HardwareIdKind: hj.GetHardwareIdKind(),
		Hostname:       hj.GetHostname(),
		Csr:            hj.GetCsr(),
		KeyFingerprint: hj.GetKeyFingerprint(),
		DateJoined:     timestamppb.New(s.d.now()),
		Version:        hj.GetVersion(),
		SourceAddress:  from,
		Rejoin:         rejoin,
	}.Build()
}

const (
	// joinAsking is how long a request counts after its host last asked: one
	// that waits asks every ten seconds.
	joinAsking = time.Minute
	// joinOthers is how many requests a row keeps beside the one in front.
	joinOthers = 4
)

// ask is the request as the row keeps it, beside what the row's join record
// already says (§33.4). Nobody who asks proved to be the host, so a request
// with another key does not take the place of one that still asks: they wait
// beside each other, the first in front, until an operator adopts one by its
// key. front says that hj is the one in front, which is the one that says
// where the host is. The certificate an adopted host goes on using meanwhile
// is kept: a CA rollover waits for it (§33.5).
func (s Core) ask(row *joinState, hj *api.HostJoin, from string, rejoin bool) (rec *api.HostJoin, front bool) {
	mine := s.joinRecord(hj, from, rejoin)
	had := row.join
	if had == nil || len(had.GetCertificate()) > 0 {
		// Nobody else waits: the record is the adopted key's.
		mine.SetHeldCertificate(had.GetCertificate())
		return mine, true
	}

	first := proto.Clone(had).(*api.HostJoin)
	first.SetOthers(nil)
	first.SetHeldCertificate(nil)
	var all []*api.HostJoin
	known := false
	for _, v := range append([]*api.HostJoin{first}, had.GetOthers()...) {
		switch {
		case v.GetKeyFingerprint() == mine.GetKeyFingerprint():
			all, known = append(all, mine), true
		case s.d.now().Sub(v.GetDateJoined().AsTime()) < joinAsking:
			all = append(all, v)
		}
	}
	if !known && len(all) <= joinOthers {
		all = append(all, mine)
	}
	if !known && len(all) > 1 {
		s.d.log().Warn("join: another key asks for the hardware id of a host that waits for adoption", "host", row.id.String(), "hardware_id", mine.GetHardwareId(),
			"key", mine.GetKeyFingerprint(), "from", from, "first", all[0].GetKeyFingerprint(), "first_from", all[0].GetSourceAddress())
	}

	front = all[0] == mine
	rec = proto.Clone(all[0]).(*api.HostJoin)
	rec.SetOthers(all[1:])
	rec.SetHeldCertificate(had.GetHeldCertificate())

	return rec, front
}

// certificateOf is the certificate an adopted host uses, whatever waits in
// its row.
func certificateOf(hj *api.HostJoin) []byte {
	if c := hj.GetCertificate(); len(c) > 0 {
		return c
	}

	return hj.GetHeldCertificate()
}

// certifiedKey is the fingerprint of the key a certificate is for, as
// HostKey.Fingerprint shows it; empty for none.
func certifiedKey(pem []byte) string {
	leaf := leafOf(pem)
	if leaf == nil {
		return ""
	}
	h := sha256.Sum256(leaf.RawSubjectPublicKeyInfo)

	return "sha256:" + hex.EncodeToString(h[:8])
}

// adopted puts the certificate issued for the request in it; what waited
// beside the request is answered with it.
func adopted(rec *api.HostJoin, pem []byte) {
	rec.SetCertificate(pem)
	rec.SetRejoin(false)
	rec.SetHeldCertificate(nil)
	rec.SetOthers(nil)
}

// issue signs the CSR a row holds and answers the PEM and the serial, from
// the CA that issues now (§33.5).
func (s Core) issue(ctx context.Context, hj *api.HostJoin, id pdid.Id, names pki.Names) (pem []byte, serial string, expires time.Time, err error) {
	ca, err := s.issuer(ctx)
	if err != nil {
		return nil, "", time.Time{}, err
	}
	c, err := ca.IssueHost(hj.GetCsr(), id, names, s.d.now())
	if err != nil {
		return nil, "", time.Time{}, err
	}

	return pki.EncodeCerts(c), pki.Serial(c), c.NotAfter, nil
}

// issuer is the CA that issues now: init's until the first rollover, the
// active stored one from then on (§33.5).
func (s Core) issuer(ctx context.Context) (*pki.CA, error) {
	set, err := s.d.Authorities().Current(ctx)
	if err != nil {
		return nil, err
	}
	if set == nil || set.Issuer == nil {
		return nil, status.Error(codes.FailedPrecondition, "this control plane has no CA; adoption cannot issue a certificate")
	}

	return set.Issuer, nil
}

// bundle is every CA a host is to trust: during a rollover the current one
// and the next, or the current one and the one it replaces (§33.5).
func (s Core) bundle(ctx context.Context) []byte {
	set, err := s.d.Authorities().Current(ctx)
	if err != nil || set == nil {
		return nil
	}

	return set.Bundle
}

// aliasFor picks a unique alias for a host from its hostname.
func aliasFor(hostname string, taken func(string) bool) string {
	base := strings.ToLower(strings.TrimSpace(hostname))
	var b strings.Builder
	for _, r := range base {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			b.WriteRune(r)
		case r == '-', r == '.', r == '_', r == ' ':
			b.WriteRune('-')
		}
	}
	base = strings.Trim(b.String(), "-")
	for strings.Contains(base, "--") {
		base = strings.ReplaceAll(base, "--", "-")
	}
	if _, err := slug.ParseAlias(base); base == "" || err != nil {
		base = "host"
	}
	if !taken(base) {
		return base
	}
	for i := 2; i < 1000; i++ {
		v := fmt.Sprintf("%s-%d", base, i)
		if !taken(v) {
			return v
		}
	}

	return base + "-" + aliasSuffix(pdid.New(DomNode))
}

// tenantFor is the tenant a producer or reader joins: the one named, or the
// only tenant there is besides the cluster's (§7).
func (s Core) tenantFor(ctx context.Context, alias string) (*api.Tenant, error) {
	if alias != "" {
		return s.own(ctx).Tenant().Get(ctx, api.TenantGetRequest_builder{
			Ref: api.TenantRef_builder{Alias: z.Ptr(alias)}.Build(),
		}.Build())
	}

	vs, err := s.own(ctx).Tenant().List(ctx, api.TenantListRequest_builder{Size: 100}.Build())
	if err != nil {
		return nil, err
	}
	var found *api.Tenant
	for _, t := range vs.GetItems() {
		if mustId(t.GetId()) == s.d.ClusterTenant {
			continue
		}
		if found != nil {
			return nil, status.Error(codes.InvalidArgument, "tenant: several tenants exist; say which one this host is for")
		}
		found = t
	}
	if found == nil {
		return nil, status.Error(codes.FailedPrecondition, "no tenant exists; run `shale init`")
	}

	return found, nil
}

// autoAdopt says whether a host nobody knew is adopted at once. A known
// host with a new key is not its question: that is readoptAuto's.
func (s Core) autoAdopt(kind pdid.Domain, hj *api.HostJoin, from string) bool {
	return s.d.AutoAdopt != nil && s.d.AutoAdopt(kind, hj, from)
}

// readoptAuto says whether a known host that presents a new key gets its
// certificate at once (`readopt: auto`, §33.4). A hardware id is a claim
// anybody can make, so whoever this trusts takes the host's identity over:
// it is its own setting, manual by default, and `auto_adopt` does not
// imply it.
func (s Core) readoptAuto() bool { return s.d.Readopt == "auto" }

// renewed puts the CSR of a renewal in a host's join record. The caller is
// the host the certificate names, so the record is that key's from here on,
// and a rejoin somebody else asked for in its name meanwhile is dropped:
// what the row shows is of the key its certificate is for (§33.4).
func renewed(rec *api.HostJoin, csr []byte) error {
	key, err := csrKey(csr)
	if err != nil {
		return err
	}
	rec.SetCsr(csr)
	rec.SetKeyFingerprint(key[:23]) // As HostKey.Fingerprint shows it.
	rec.SetRejoin(false)
	rec.SetHeldCertificate(nil)
	rec.SetOthers(nil)

	return nil
}

// moved says that a patch was refused because a test it carried did not
// hold: the row was written after it was read. The generated servers
// answer FAILED_PRECONDITION for that and for refusals of other kinds, and
// their reason tells this one apart (payday's docs/guide/errors.md).
func moved(err error) bool {
	return pderr.ReasonOf(err) == pderr.PatchTestFailed
}

// pollMoved is a join poll's write refused because the host's row moved
// after the poll read it; wait is what the poll answers if it is refused
// so again.
type pollMoved struct {
	error
	wait *api.JoinAnswer
}

func (e pollMoved) Unwrap() error { return e.error }

// pollWrote is what a join poll's write answered: refused because the row
// moved, it carries the poll's answer as it stood before the write, which
// is waiting.
func pollWrote(err error, answer *api.JoinAnswer_builder) error {
	if moved(err) {
		return pollMoved{err, answer.Build()}
	}

	return err
}

// polled runs a host's join poll (§33.4), and once more when its write is
// refused because the host's row moved after the poll read it. A poll
// reads the row outside any transaction, decides, and writes the join
// record with the version it read, so that it never writes over what it
// did not read: an adoption that committed in between, certificate and
// all. Run again, it reads that adoption and answers its certificate in
// the same call. Refused a second time, it answers what it would have
// answered had its write landed, waiting: the host asks again in ten
// seconds, and nothing is lost but those.
func polled[R any](s Core, kind string, poll func() (R, error), answer func(*api.JoinAnswer) R) (R, error) {
	r, err := poll()
	var m pollMoved
	if !errors.As(err, &m) {
		return r, err
	}
	if r, err = poll(); !errors.As(err, &m) {
		return r, err
	}
	s.d.log().Warn("join: the host's row moved twice while it polled; answered waiting", "kind", kind, "host", mustId(m.wait.GetId()).String(), "alias", m.wait.GetAlias())

	return answer(m.wait), nil
}

// ---- Producer ----------------------------------------------------------

type coreProducer struct {
	Core
	api.ProducerServiceServer
}

func (s Core) Producer() api.ProducerServiceServer {
	return coreProducer{s, s.Next().Producer()}
}

func (s coreProducer) Join(ctx context.Context, req *api.ProducerJoinRequest) (*api.ProducerJoinResponse, error) {
	from, err := s.joinFrom(ctx)
	if err != nil {
		return nil, err
	}
	hj := req.GetHost()
	if err := validateJoin(hj); err != nil {
		return nil, err
	}

	t, err := s.tenantFor(ctx, req.GetTenant())
	if err != nil {
		return nil, err
	}
	tid := mustId(t.GetId())

	ifs := s.reported(req.GetInterfaces())

	return polled(s.Core, "producer", func() (*api.ProducerJoinResponse, error) {
		return s.join(ctx, hj, ifs, from, tid)
	}, func(a *api.JoinAnswer) *api.ProducerJoinResponse {
		return api.ProducerJoinResponse_builder{Answer: a}.Build()
	})
}

// join is one poll of Join: the row read, a decision, and its write.
func (s coreProducer) join(ctx context.Context, hj *api.HostJoin, ifs []*api.HostInterface, from string, tid pdid.Id) (*api.ProducerJoinResponse, error) {
	row, err := s.ent(ctx).Producer.Query().
		Where(producer.HardwareIdEQ(strings.ToLower(hj.GetHardwareId())), producer.TenantIdEQ(tid.Uuid()), producer.DateErasedIsNil()).
		First(ctx)
	if err != nil && !ent.IsNotFound(err) {
		return nil, err
	}
	if s.d.joinHeld != nil {
		s.d.joinHeld(ctx)
	}

	var js *joinState
	if row != nil {
		js = &joinState{id: pdid.Id(row.Id), state: api.HostState(row.State), join: row.Join, certSerial: row.CertSerial, version: timestamppb.New(row.DateUpdated)}
	}

	answer := api.JoinAnswer_builder{State: api.HostState_HOST_STATE_PENDING, CaBundle: s.bundle(ctx)}
	switch s.decide(js, hj) {
	case decCreate:
		added, err := s.makeRoom(ctx, from, s.waitingProducers())
		if err != nil {
			return nil, err
		}
		defer added()
		id := pdid.New(DomProducer)
		// Leave alias generation and collision retries to the server's namer.
		created, err := s.own(ctx).Producer().Add(ctx, api.ProducerAddRequest_builder{
			Id:         id.Bytes(),
			Tenant:     tenantRef(tid),
			HardwareId: strings.ToLower(hj.GetHardwareId()),
			Hostname:   hj.GetHostname(),
			State:      api.HostState_HOST_STATE_PENDING,
			Join:       s.joinRecord(hj, from, false),
			Version:    hj.GetVersion(),
			Interfaces: ifs,
			Network:    s.located(nil, ifs, ""),
		}.Build())
		if err != nil {
			return nil, err
		}
		alias := created.GetAlias()
		answer.Id = id.Bytes()
		answer.Alias = alias
		// The command as it is typed (§32): a tenanted row is named
		// `@tenant/alias`, and the set is the rest of the request, as it is
		// for every custom verb.
		who := alias
		if t, err := s.ent(ctx).Tenant.Get(ctx, tid.Uuid()); err == nil && t.Alias != "" {
			who = "@" + t.Alias + "/" + alias
		}
		answer.Message = `waiting for adoption: shale producer adopt ` + who + ` '{"set":{"id":"<set>"}}'`
	case decPending:
		answer.Id = js.id.Bytes()
		answer.Alias = row.Alias
		answer.Message = "waiting for adoption"
		answer.Rejoin = js.join.GetRejoin()
		rec, front := s.ask(js, hj, from, js.join.GetRejoin())
		patch := api.ProducerPatchRequest_builder{
			Ref:         api.ProducerRef_builder{Id: js.id.Bytes()}.Build(),
			Join:        rec,
			DateUpdated: js.version,
		}
		if front {
			patch.Interfaces = changed(row.Interfaces, ifs)
			patch.Network = s.located(row.Network, said(ifs, row.Interfaces), "")
			patch.Hostname = z.Ptr(hj.GetHostname())
			patch.Version = z.Ptr(hj.GetVersion())
		}
		if _, err := s.own(ctx).Producer().Patch(ctx, patch.Build()); err != nil {
			return nil, pollWrote(err, &answer)
		}
	case decIssued:
		answer.State = api.HostState_HOST_STATE_ADOPTED
		answer.Id = js.id.Bytes()
		answer.Alias = row.Alias
		answer.Certificate = certificateOf(js.join)
	case decRejoin:
		answer.Id = js.id.Bytes()
		answer.Alias = row.Alias
		answer.Rejoin = true
		answer.Message = "known host, new key: waiting for adoption"
		if s.readoptAuto() {
			rec := s.joinRecord(hj, from, true)
			pem, serial, exp, err := s.issue(ctx, rec, js.id, pki.Names{})
			if err != nil {
				return nil, err
			}
			rec.SetCertificate(pem)
			if _, err := s.own(ctx).Producer().Patch(ctx, api.ProducerPatchRequest_builder{
				Ref:             api.ProducerRef_builder{Id: js.id.Bytes()}.Build(),
				Join:            rec,
				CertSerial:      z.Ptr(serial),
				DateCertExpired: timestamppb.New(exp),
				Hostname:        z.Ptr(hj.GetHostname()),
				Version:         z.Ptr(hj.GetVersion()),
				DateUpdated:     js.version,
			}.Build()); err != nil {
				return nil, pollWrote(err, &answer)
			}
			answer.State = api.HostState_HOST_STATE_ADOPTED
			answer.Certificate = pem
			answer.Message = ""
		} else {
			rec, front := s.ask(js, hj, from, true)
			var hostname, version *string
			if front {
				hostname, version = z.Ptr(hj.GetHostname()), z.Ptr(hj.GetVersion())
			}
			if _, err := s.own(ctx).Producer().Patch(ctx, api.ProducerPatchRequest_builder{
				Ref:         api.ProducerRef_builder{Id: js.id.Bytes()}.Build(),
				Join:        rec,
				Hostname:    hostname,
				Version:     version,
				DateUpdated: js.version,
			}.Build()); err != nil {
				return nil, pollWrote(err, &answer)
			}
		}
	}

	return api.ProducerJoinResponse_builder{Answer: answer.Build()}.Build(), nil
}

// Adopt accepts a pending producer and assigns its set; the site follows the
// set (§33.4).
// Patch is a person's for the alias, the name, the description, the
// labels, and the live policy (§39.3). The rest of the row is the system's
// and the custom verbs' (adopt, erase, the heartbeat), and a patch naming
// any of it is refused rather than let set a state nothing else agrees
// with.
func (s coreProducer) Patch(ctx context.Context, req *api.ProducerPatchRequest) (*api.Producer, error) {
	if _, err := actor(ctx); err != nil {
		return nil, err
	}
	if req.HasSite() || req.HasSiteNull() || req.HasSet() || req.HasSetNull() || req.HasHardwareId() || req.HasHostname() ||
		req.HasState() || req.HasCertSerial() || req.HasJoin() || req.HasJoinNull() || req.HasDateAdopted() || req.HasDateAdoptedNull() ||
		req.HasDateSeen() || req.HasDateSeenNull() || req.HasDateCertExpired() || req.HasDateCertExpiredNull() ||
		req.HasRelay() || req.HasRelayNull() || req.HasSatellite() || req.HasSatelliteNull() || req.HasStatus() || req.HasStatusNull() ||
		req.HasVersion() || req.HasCaHash() || req.HasUnfed() || req.HasRelayPinned() ||
		len(req.GetInterfaces()) > 0 || req.HasNetwork() || req.HasNetworkNull() {
		return nil, status.Error(codes.PermissionDenied, "a producer's alias, name, desc, labels and live are a person's to patch; the rest of the row is the system's")
	}

	return s.ProducerServiceServer.Patch(ctx, req)
}

func (s coreProducer) Adopt(ctx context.Context, req *api.ProducerAdoptRequest) (*api.Producer, error) {
	if _, err := actor(ctx); err != nil {
		return nil, err
	}
	if req.GetSet() == nil {
		return nil, invalid("set", "a producer is adopted for a set")
	}

	p, err := s.ProducerServiceServer.Get(ctx, api.ProducerGetRequest_builder{
		Ref: req.GetRef(),
	}.Build())
	if err != nil {
		return nil, err
	}
	set, err := s.Next().Set().Get(ctx, api.SetGetRequest_builder{Ref: req.GetSet()}.Build())
	if err != nil {
		return nil, err
	}
	if string(set.GetTenant().GetId()) != string(p.GetTenant().GetId()) {
		return nil, invalid("set", "a set of another tenant")
	}

	// One producer per set.
	others, err := s.ent(ctx).Producer.Query().
		Where(producer.SetIdEQ(mustId(set.GetId()).Uuid()), producer.DateErasedIsNil(), producer.IdNEQ(mustId(p.GetId()).Uuid())).
		Count(ctx)
	if err != nil {
		return nil, err
	}
	if others > 0 {
		return nil, failed("set %s already has a producer", set.GetAlias())
	}

	asked, err := adoptedFor(p.GetJoin(), req.GetKeyFingerprint())
	if err != nil {
		return nil, err
	}
	p.SetJoin(asked)
	rec := p.GetJoin()
	if rec == nil || len(rec.GetCsr()) == 0 {
		return nil, failed("this producer has no pending join request")
	}
	pem, serial, exp, err := s.issue(ctx, rec, mustId(p.GetId()), pki.Names{})
	if err != nil {
		return nil, err
	}
	adopted(rec, pem)

	patch := api.ProducerPatchRequest_builder{
		Ref:             api.ProducerRef_builder{Id: p.GetId()}.Build(),
		Set:             api.SetRef_builder{Id: set.GetId()}.Build(),
		State:           z.Ptr(api.HostState_HOST_STATE_ADOPTED),
		Join:            rec,
		CertSerial:      z.Ptr(serial),
		DateAdopted:     timestamppb.New(s.d.now()),
		DateCertExpired: timestamppb.New(exp),
		DateUpdated:     p.GetDateUpdated(),
	}
	if a := strings.TrimSpace(req.GetAlias()); a != "" {
		patch.Alias = z.Ptr(a)
	}

	// The set's site as it is now, held while the producer is written: a
	// set placed in a site meanwhile has its producer placed with it (§7).
	var out *api.Producer
	err = s.tx(ctx, func(ctx context.Context, nx api.Server) error {
		site, err := s.heldSite(ctx, set.GetId())
		if err != nil {
			return err
		}
		if len(site) > 0 {
			patch.Site = siteRefOf(site)
		} else {
			patch.SiteNull = z.Ptr(true)
		}
		out, err = nx.Producer().Patch(ctx, patch.Build())

		return err
	})
	if err != nil {
		return nil, err
	}

	return out, nil
}

func (s coreProducer) RenewCertificate(ctx context.Context, req *api.ProducerRenewCertificateRequest) (*api.ProducerRenewCertificateResponse, error) {
	f, err := actor(ctx)
	if err != nil {
		return nil, err
	}
	if kindOf(f.Actor) != DomProducer {
		return nil, status.Error(codes.PermissionDenied, "only a producer renews its own certificate")
	}
	if _, err := x509.ParseCertificateRequest(req.GetCsr()); err != nil {
		return nil, invalid("csr", err.Error())
	}

	p, err := s.own(ctx).Producer().Get(ctx, api.ProducerGetRequest_builder{Ref: api.ProducerRef_builder{Id: f.Actor.Bytes()}.Build()}.Build())
	if err != nil {
		return nil, err
	}
	rec := p.GetJoin()
	if rec == nil {
		rec = &api.HostJoin{}
	}
	if err := renewed(rec, req.GetCsr()); err != nil {
		return nil, err
	}
	pem, serial, exp, err := s.issue(ctx, rec, f.Actor, pki.Names{})
	if err != nil {
		return nil, err
	}
	rec.SetCertificate(pem)
	if _, err := s.own(ctx).Producer().Patch(ctx, api.ProducerPatchRequest_builder{
		Ref:              api.ProducerRef_builder{Id: p.GetId()}.Build(),
		Join:             rec,
		CertSerial:       z.Ptr(serial),
		DateCertExpired:  timestamppb.New(exp),
		DateUpdatedForce: z.Ptr(true),
	}.Build()); err != nil {
		return nil, err
	}

	return api.ProducerRenewCertificateResponse_builder{Certificate: pem, CaBundle: s.bundle(ctx)}.Build(), nil
}

func (s coreProducer) Heartbeat(ctx context.Context, req *api.ProducerHeartbeatRequest) (*api.ProducerHeartbeatResponse, error) {
	f, err := actor(ctx)
	if err != nil {
		return nil, err
	}
	if kindOf(f.Actor) != DomProducer {
		return nil, status.Error(codes.PermissionDenied, "only a producer heartbeats")
	}

	p, err := s.own(ctx).Producer().Get(ctx, api.ProducerGetRequest_builder{
		Ref: api.ProducerRef_builder{Id: f.Actor.Bytes()}.Build(),
	}.Build())
	if err != nil {
		return nil, err
	}

	reports, err := s.cameraSourceReports(ctx, p, req.GetSources())
	if err != nil {
		return nil, err
	}
	now := s.d.now()
	ifs := s.reported(req.GetInterfaces())
	if _, err := s.own(ctx).Producer().Patch(ctx, api.ProducerPatchRequest_builder{
		Ref:      api.ProducerRef_builder{Id: p.GetId()}.Build(),
		DateSeen: timestamppb.New(now),
		Status: api.ProducerStatus_builder{
			Sources:      reports,
			Load:         req.GetLoad(),
			DateReported: timestamppb.New(now),
			Admission:    admissionOf(req.GetAdmission(), now),
			Upload:       uploadReportOf(req.GetUpload()),
		}.Build(),
		Version:          z.Ptr(req.GetVersion()),
		CaHash:           z.Ptr(req.GetCaHash()),
		Interfaces:       changed(p.GetInterfaces(), ifs),
		Network:          s.located(p.GetNetwork(), said(ifs, p.GetInterfaces()), observed(ctx)),
		DateUpdatedForce: z.Ptr(true),
	}.Build()); err != nil {
		return nil, err
	}

	// Starvation accounting on each source (§38.5).
	suggestions, err := s.starvation(ctx, p, req.GetUplink(), reports)
	if err != nil {
		return nil, err
	}

	resp := api.ProducerHeartbeatResponse_builder{Suggestions: suggestions}
	if len(p.GetSet().GetId()) > 0 {
		if set, err := s.own(ctx).Set().Get(ctx, api.SetGetRequest_builder{Ref: api.SetRef_builder{Id: p.GetSet().GetId()}.Build()}.Build()); err == nil {
			resp.ProfileVersion = set.GetProfileVersion()
			// The satellite first: the relay is one it can reach (§41.2). A
			// producer that does not ask for a satellite, and has none to
			// let go, costs nothing here: every producer before satellites,
			// and every one on `direct`.
			if wants := wantsSatellite(req.GetUpload()); wants || len(p.GetSatellite().GetId()) > 0 {
				if sa, err := s.satelliteAssignment(ctx, f.Actor, set, wants); err != nil {
					s.d.log().Warn("satellite assignment", "producer", p.GetAlias(), "err", err.Error())
				} else if sa != nil {
					resp.Satellite = sa
				}
			}
			if ra, err := s.relayAssignment(ctx, f.Actor, set); err == nil && ra != nil {
				resp.Relay = ra
			}
		}
	}
	if exp := p.GetDateCertExpired(); exp != nil && now.After(renewAt(p.GetDateAdopted(), exp)) {
		resp.RenewCertificate = true
	}
	if s.renewForCa(ctx, req.GetCaHash(), certificateOf(p.GetJoin())) {
		resp.RenewCertificate = true
	}

	return resp.Build(), nil
}

// wantsSatellite says whether a producer's upload report asks for a
// satellite (§41.5).
func wantsSatellite(v *api.UploadReport) bool {
	return v.GetVia() == "satellite" || v.GetVia() == "auto"
}

// uploadReportOf is what the CP keeps of a producer's upload report
// (§41.5): a path it knows, counts that are not negative, and a satellite
// id that is one. Anything else is not kept, rather than failing the
// heartbeat.
func uploadReportOf(v *api.UploadReport) *api.UploadReport {
	if v == nil {
		return nil
	}
	switch v.GetVia() {
	case "direct", "satellite", "auto":
	default:
		return nil
	}
	if v.GetThroughSatellite() < 0 || v.GetDirect() < 0 || v.GetFallbacks() < 0 ||
		v.GetHandedOff() < 0 || v.GetHandedOffBytes() < 0 || v.GetPassed() < 0 {
		return nil
	}
	if id := v.GetSatelliteId(); len(id) > 0 {
		if v, err := pdid.From(id); err != nil || v.Domain() != DomSatellite {
			return nil
		}
	}
	// The retain policy, which only these name (§12.2, §41.9); an empty
	// one is a producer that does not say.
	retain := v.GetRetain()
	switch retain {
	case "", "committed", "written", "accepted":
	default:
		retain = ""
	}
	// The sources whose live it hands the satellite (§41.8): Source ids, at
	// most as many as a publish token names. The satellite's feed token
	// names those of them the producer's own names, and no others.
	switch v.GetLiveFeed() {
	case "", "auto", "producer":
	default:
		return nil
	}
	if len(v.GetLiveSources()) > maxLiveSources {
		return nil
	}
	for _, id := range v.GetLiveSources() {
		if v, err := pdid.From(id); err != nil || v.Domain() != DomSource {
			return nil
		}
	}

	return api.UploadReport_builder{
		Via:              v.GetVia(),
		SatelliteId:      v.GetSatelliteId(),
		ThroughSatellite: v.GetThroughSatellite(),
		Direct:           v.GetDirect(),
		Fallbacks:        v.GetFallbacks(),
		Retain:           retain,
		HandedOff:        v.GetHandedOff(),
		HandedOffBytes:   v.GetHandedOffBytes(),
		Passed:           v.GetPassed(),
		LiveSources:      v.GetLiveSources(),
		LiveFeed:         v.GetLiveFeed(),
	}.Build()
}

// maxLiveSources bounds the sources a producer says it hands its satellite:
// as many as a relay takes in one publish token.
const maxLiveSources = 4096

// maxAdmissionSources bounds the cameras one heartbeat says are waiting: an
// assignment holds at most 500.
const maxAdmissionSources = 512

// admissionOf is what the CP keeps of a producer's admission wait (§38.5):
// a reason it knows, amounts that are not negative, Source ids that are
// ids, at most maxAdmissionSources of them, and a start no later than now.
// Anything else is not kept, rather than failing the heartbeat that carries
// the producer's health.
func admissionOf(v *api.AdmissionWait, now time.Time) *api.AdmissionWait {
	if v == nil {
		return nil
	}
	reason := v.GetReason()
	if _, ok := api.AdmissionWaitReason_name[int32(reason)]; !ok || reason == api.AdmissionWaitReason_ADMISSION_WAIT_REASON_UNSPECIFIED {
		return nil
	}
	if v.GetRequired() < 0 || v.GetAvailable() < 0 || v.GetCatalogRevision() < 0 || len(v.GetSourceIds()) > maxAdmissionSources {
		return nil
	}
	for _, id := range v.GetSourceIds() {
		if _, err := pdid.From(id); err != nil {
			return nil
		}
	}
	since := now
	if s := v.GetDateSince(); s != nil && s.IsValid() && s.AsTime().Before(now) {
		since = s.AsTime()
	}

	return api.AdmissionWait_builder{
		Reason:          reason,
		Required:        v.GetRequired(),
		Available:       v.GetAvailable(),
		SourceIds:       v.GetSourceIds(),
		CatalogRevision: v.GetCatalogRevision(),
		DateSince:       timestamppb.New(since),
	}.Build()
}

// renewAt is two thirds of the way from issue to expiry (§33.5).
func renewAt(issued, expires *timestamppb.Timestamp) time.Time {
	e := expires.AsTime()
	i := e.Add(-pki.HostLifetime)
	if issued != nil && issued.AsTime().After(i) {
		i = issued.AsTime()
	}

	return i.Add(time.Duration(float64(e.Sub(i)) * pki.RenewFraction))
}

func (s coreProducer) Relay(ctx context.Context, req *api.ProducerRelayRequest) (*api.ProducerRelayResponse, error) {
	f, err := actor(ctx)
	if err != nil {
		return nil, err
	}
	if kindOf(f.Actor) != DomProducer {
		return nil, status.Error(codes.PermissionDenied, "only a producer asks for its relay")
	}
	p, err := s.own(ctx).Producer().Get(ctx, api.ProducerGetRequest_builder{Ref: api.ProducerRef_builder{Id: f.Actor.Bytes()}.Build()}.Build())
	if err != nil {
		return nil, err
	}
	if len(p.GetSet().GetId()) == 0 {
		return nil, failed("this producer has no set")
	}
	set, err := s.own(ctx).Set().Get(ctx, api.SetGetRequest_builder{Ref: api.SetRef_builder{Id: p.GetSet().GetId()}.Build()}.Build())
	if err != nil {
		return nil, err
	}
	ra, err := s.relayAssignment(ctx, f.Actor, set)
	if err != nil {
		return nil, err
	}
	if ra == nil {
		return nil, status.Error(codes.Unavailable, "no relay is available")
	}

	return api.ProducerRelayResponse_builder{Relay: ra}.Build(), nil
}

// ---- Reader ------------------------------------------------------------

type coreReader struct {
	Core
	api.ReaderServiceServer
}

func (s Core) Reader() api.ReaderServiceServer {
	return coreReader{s, s.Next().Reader()}
}

func (s coreReader) Join(ctx context.Context, req *api.ReaderJoinRequest) (*api.ReaderJoinResponse, error) {
	from, err := s.joinFrom(ctx)
	if err != nil {
		return nil, err
	}
	hj := req.GetHost()
	if err := validateJoin(hj); err != nil {
		return nil, err
	}

	t, err := s.tenantFor(ctx, req.GetTenant())
	if err != nil {
		return nil, err
	}
	tid := mustId(t.GetId())

	ifs := s.reported(req.GetInterfaces())

	return polled(s.Core, "reader", func() (*api.ReaderJoinResponse, error) {
		return s.join(ctx, hj, ifs, from, tid)
	}, func(a *api.JoinAnswer) *api.ReaderJoinResponse {
		return api.ReaderJoinResponse_builder{Answer: a}.Build()
	})
}

// join is one poll of Join, as a producer's is.
func (s coreReader) join(ctx context.Context, hj *api.HostJoin, ifs []*api.HostInterface, from string, tid pdid.Id) (*api.ReaderJoinResponse, error) {
	row, err := s.ent(ctx).Reader.Query().
		Where(reader.HardwareIdEQ(strings.ToLower(hj.GetHardwareId())), reader.TenantIdEQ(tid.Uuid()), reader.DateErasedIsNil()).
		First(ctx)
	if err != nil && !ent.IsNotFound(err) {
		return nil, err
	}
	if s.d.joinHeld != nil {
		s.d.joinHeld(ctx)
	}
	var js *joinState
	if row != nil {
		js = &joinState{id: pdid.Id(row.Id), state: api.HostState(row.State), join: row.Join, certSerial: row.CertSerial, version: timestamppb.New(row.DateUpdated)}
	}

	answer := api.JoinAnswer_builder{State: api.HostState_HOST_STATE_PENDING, CaBundle: s.bundle(ctx)}
	switch s.decide(js, hj) {
	case decCreate:
		added, err := s.makeRoom(ctx, from, s.waitingReaders())
		if err != nil {
			return nil, err
		}
		defer added()
		id := pdid.New(DomReader)
		alias := aliasFor(hj.GetHostname(), func(a string) bool {
			n, _ := s.ent(ctx).Reader.Query().Where(reader.AliasEQ(a), reader.TenantIdEQ(tid.Uuid()), reader.DateErasedIsNil()).Count(ctx)
			return n > 0
		})
		if _, err := s.own(ctx).Reader().Add(ctx, api.ReaderAddRequest_builder{
			Id:         id.Bytes(),
			Tenant:     tenantRef(tid),
			Alias:      alias,
			HardwareId: strings.ToLower(hj.GetHardwareId()),
			Hostname:   hj.GetHostname(),
			State:      api.HostState_HOST_STATE_PENDING,
			Join:       s.joinRecord(hj, from, false),
			Version:    hj.GetVersion(),
			Interfaces: ifs,
			Network:    s.located(nil, ifs, ""),
		}.Build()); err != nil {
			return nil, err
		}
		answer.Id = id.Bytes()
		answer.Alias = alias
		// The command as it is typed (§32), as a producer is told.
		who := alias
		if t, err := s.ent(ctx).Tenant.Get(ctx, tid.Uuid()); err == nil && t.Alias != "" {
			who = "@" + t.Alias + "/" + alias
		}
		answer.Message = "waiting for adoption: shale reader adopt " + who
	case decPending:
		answer.Id = js.id.Bytes()
		answer.Alias = row.Alias
		answer.Message = "waiting for adoption"
		rec, front := s.ask(js, hj, from, js.join.GetRejoin())
		patch := api.ReaderPatchRequest_builder{
			Ref:         api.ReaderRef_builder{Id: js.id.Bytes()}.Build(),
			Join:        rec,
			DateUpdated: js.version,
		}
		if front {
			patch.Interfaces = changed(row.Interfaces, ifs)
			patch.Network = s.located(row.Network, said(ifs, row.Interfaces), "")
			patch.Hostname = z.Ptr(hj.GetHostname())
		}
		if _, err := s.own(ctx).Reader().Patch(ctx, patch.Build()); err != nil {
			return nil, pollWrote(err, &answer)
		}
	case decIssued:
		answer.State = api.HostState_HOST_STATE_ADOPTED
		answer.Id = js.id.Bytes()
		answer.Alias = row.Alias
		answer.Certificate = certificateOf(js.join)
	case decRejoin:
		answer.Id = js.id.Bytes()
		answer.Alias = row.Alias
		answer.Rejoin = true
		answer.Message = "known host, new key: waiting for adoption"
		if s.readoptAuto() {
			rec := s.joinRecord(hj, from, true)
			pem, serial, exp, err := s.issue(ctx, rec, js.id, pki.Names{})
			if err != nil {
				return nil, err
			}
			rec.SetCertificate(pem)
			if _, err := s.own(ctx).Reader().Patch(ctx, api.ReaderPatchRequest_builder{
				Ref:             api.ReaderRef_builder{Id: js.id.Bytes()}.Build(),
				Join:            rec,
				CertSerial:      z.Ptr(serial),
				DateCertExpired: timestamppb.New(exp),
				DateUpdated:     js.version,
			}.Build()); err != nil {
				return nil, pollWrote(err, &answer)
			}
			answer.State = api.HostState_HOST_STATE_ADOPTED
			answer.Certificate = pem
			answer.Message = ""
		} else {
			rec, _ := s.ask(js, hj, from, true)
			if _, err := s.own(ctx).Reader().Patch(ctx, api.ReaderPatchRequest_builder{
				Ref:         api.ReaderRef_builder{Id: js.id.Bytes()}.Build(),
				Join:        rec,
				DateUpdated: js.version,
			}.Build()); err != nil {
				return nil, pollWrote(err, &answer)
			}
		}
	}

	return api.ReaderJoinResponse_builder{Answer: answer.Build()}.Build(), nil
}

func (s coreReader) Adopt(ctx context.Context, req *api.ReaderAdoptRequest) (*api.Reader, error) {
	f, err := actor(ctx)
	if err != nil {
		return nil, err
	}

	r, err := s.ReaderServiceServer.Get(ctx, api.ReaderGetRequest_builder{
		Ref: req.GetRef(),
	}.Build())
	if err != nil {
		return nil, err
	}
	asked, err := adoptedFor(r.GetJoin(), req.GetKeyFingerprint())
	if err != nil {
		return nil, err
	}
	r.SetJoin(asked)
	rec := r.GetJoin()
	if rec == nil || len(rec.GetCsr()) == 0 {
		return nil, failed("this reader has no pending join request")
	}
	pem, serial, exp, err := s.issue(ctx, rec, mustId(r.GetId()), pki.Names{})
	if err != nil {
		return nil, err
	}
	adopted(rec, pem)

	// Adopting a reader that is already adopted -- a known host with a new
	// key, after its certificate expired or its state was lost (§33.4) --
	// puts it back as it was: its sites stay unless the request names
	// others, which then replace them. Only a first adoption reads no
	// sites as the whole tenant, so taking a reader back never widens what
	// it may read.
	readopt := r.GetState() == api.HostState_HOST_STATE_ADOPTED
	scope := !readopt || len(req.GetSites()) > 0

	var out *api.Reader
	err = s.tx(ctx, func(ctx context.Context, nx api.Server) error {
		patch := api.ReaderPatchRequest_builder{
			Ref:             api.ReaderRef_builder{Id: r.GetId()}.Build(),
			State:           z.Ptr(api.HostState_HOST_STATE_ADOPTED),
			Join:            rec,
			CertSerial:      z.Ptr(serial),
			DateAdopted:     timestamppb.New(s.d.now()),
			DateCertExpired: timestamppb.New(exp),
			DateUpdated:     r.GetDateUpdated(),
		}
		if scope {
			patch.AllSites = z.Ptr(len(req.GetSites()) == 0)
		}
		if a := strings.TrimSpace(req.GetAlias()); a != "" {
			patch.Alias = z.Ptr(a)
		}
		v, err := nx.Reader().Patch(ctx, patch.Build())
		if err != nil {
			return err
		}
		out = v

		if readopt && scope {
			ids, err := s.ent(ctx).SiteMember.Query().Where(sitemember.ReaderIdEQ(mustId(r.GetId()).Uuid())).Ids(ctx)
			if err != nil {
				return err
			}
			for _, id := range ids {
				if _, err := nx.SiteMember().Erase(ctx, api.SiteMemberRef_builder{Id: pdid.Id(id).Bytes()}.Build()); err != nil {
					return err
				}
			}
		}
		for _, site := range req.GetSites() {
			st, err := nx.Site().Get(ctx, api.SiteGetRequest_builder{Ref: site}.Build())
			if err != nil {
				return err
			}
			if _, err := nx.SiteMember().Add(ctx, api.SiteMemberAddRequest_builder{
				Tenant: tenantRef(f.Tenant),
				Site:   api.SiteRef_builder{Id: st.GetId()}.Build(),
				Reader: api.ReaderRef_builder{Id: r.GetId()}.Build(),
			}.Build()); err != nil {
				return err
			}
		}

		return nil
	})
	if err != nil {
		return nil, err
	}

	return out, nil
}

func (s coreReader) RenewCertificate(ctx context.Context, req *api.ReaderRenewCertificateRequest) (*api.ReaderRenewCertificateResponse, error) {
	f, err := actor(ctx)
	if err != nil {
		return nil, err
	}
	if kindOf(f.Actor) != DomReader {
		return nil, status.Error(codes.PermissionDenied, "only a reader renews its own certificate")
	}
	if _, err := x509.ParseCertificateRequest(req.GetCsr()); err != nil {
		return nil, invalid("csr", err.Error())
	}
	r, err := s.own(ctx).Reader().Get(ctx, api.ReaderGetRequest_builder{Ref: api.ReaderRef_builder{Id: f.Actor.Bytes()}.Build()}.Build())
	if err != nil {
		return nil, err
	}
	rec := r.GetJoin()
	if rec == nil {
		rec = &api.HostJoin{}
	}
	if err := renewed(rec, req.GetCsr()); err != nil {
		return nil, err
	}
	pem, serial, exp, err := s.issue(ctx, rec, f.Actor, pki.Names{})
	if err != nil {
		return nil, err
	}
	rec.SetCertificate(pem)
	if _, err := s.own(ctx).Reader().Patch(ctx, api.ReaderPatchRequest_builder{
		Ref:              api.ReaderRef_builder{Id: r.GetId()}.Build(),
		Join:             rec,
		CertSerial:       z.Ptr(serial),
		DateCertExpired:  timestamppb.New(exp),
		DateUpdatedForce: z.Ptr(true),
	}.Build()); err != nil {
		return nil, err
	}

	return api.ReaderRenewCertificateResponse_builder{Certificate: pem, CaBundle: s.bundle(ctx)}.Build(), nil
}

func (s coreReader) Heartbeat(ctx context.Context, req *api.ReaderHeartbeatRequest) (*api.ReaderHeartbeatResponse, error) {
	f, err := actor(ctx)
	if err != nil {
		return nil, err
	}
	if kindOf(f.Actor) != DomReader {
		return nil, status.Error(codes.PermissionDenied, "only a reader heartbeats")
	}
	r, err := s.own(ctx).Reader().Get(ctx, api.ReaderGetRequest_builder{Ref: api.ReaderRef_builder{Id: f.Actor.Bytes()}.Build()}.Build())
	if err != nil {
		return nil, err
	}
	now := s.d.now()
	ifs := s.reported(req.GetInterfaces())
	if _, err := s.own(ctx).Reader().Patch(ctx, api.ReaderPatchRequest_builder{
		Ref:              api.ReaderRef_builder{Id: r.GetId()}.Build(),
		DateSeen:         timestamppb.New(now),
		Version:          z.Ptr(req.GetVersion()),
		CaHash:           z.Ptr(req.GetCaHash()),
		Interfaces:       changed(r.GetInterfaces(), ifs),
		Network:          s.located(r.GetNetwork(), said(ifs, r.GetInterfaces()), observed(ctx)),
		DateUpdatedForce: z.Ptr(true),
	}.Build()); err != nil {
		return nil, err
	}
	resp := api.ReaderHeartbeatResponse_builder{}
	if exp := r.GetDateCertExpired(); exp != nil && now.After(renewAt(r.GetDateAdopted(), exp)) {
		resp.RenewCertificate = true
	}
	if s.renewForCa(ctx, req.GetCaHash(), certificateOf(r.GetJoin())) {
		resp.RenewCertificate = true
	}

	return resp.Build(), nil
}

// ---- Node --------------------------------------------------------------

type coreNode struct {
	Core
	api.NodeServiceServer
}

func (s Core) Node() api.NodeServiceServer {
	return coreNode{s, s.Next().Node()}
}

// outdated says whether a host's certificate lacks a name the active
// address policy hands out for it, as it does once a policy that names
// hosts is activated or changed (§33.5): its heartbeat answer then asks it
// to renew, and the renewal carries the names of the policy then active.
func (s Core) outdated(ctx context.Context, n NodeAddresses, cert []byte) bool {
	if s.d.CA == nil || len(cert) == 0 {
		return false
	}
	_, _, _, address, err := s.policies(ctx)
	if err != nil {
		return false
	}

	return !certCovers(cert, policyNames(n, address))
}

func (s Core) nodeNames(ctx context.Context, id pdid.Id, alias string, ifs []*api.HostInterface, data string) pki.Names {
	_, _, _, address, _ := s.policies(ctx)
	dns, ips := NamesFor(NodeAddresses{Id: id, Alias: alias, Interfaces: ifs, DataAddress: data}, address)

	return pki.Names{DNS: dns, IPs: ips}
}

func (s coreNode) Join(ctx context.Context, req *api.NodeJoinRequest) (*api.NodeJoinResponse, error) {
	from, err := s.joinFrom(ctx)
	if err != nil {
		return nil, err
	}
	hj := req.GetHost()
	if err := validateJoin(hj); err != nil {
		return nil, err
	}
	if err := validateNodeAddresses(req.GetInterfaces(), req.GetControlAddress(), req.GetDataAddress()); err != nil {
		return nil, err
	}

	return polled(s.Core, "node", func() (*api.NodeJoinResponse, error) {
		return s.join(ctx, req, from)
	}, func(a *api.JoinAnswer) *api.NodeJoinResponse {
		return api.NodeJoinResponse_builder{Answer: a}.Build()
	})
}

// join is one poll of Join, as a producer's is.
func (s coreNode) join(ctx context.Context, req *api.NodeJoinRequest, from string) (*api.NodeJoinResponse, error) {
	hj := req.GetHost()
	row, err := s.ent(ctx).Node.Query().
		Where(node.HardwareIdEQ(strings.ToLower(hj.GetHardwareId())), node.DateErasedIsNil()).
		First(ctx)
	if err != nil && !ent.IsNotFound(err) {
		return nil, err
	}
	if s.d.joinHeld != nil {
		s.d.joinHeld(ctx)
	}
	var js *joinState
	if row != nil {
		js = &joinState{id: pdid.Id(row.Id), state: api.HostState(row.State), join: row.Join, certSerial: row.CertSerial, version: timestamppb.New(row.DateUpdated)}
	}

	answer := api.JoinAnswer_builder{State: api.HostState_HOST_STATE_PENDING, CaBundle: s.bundle(ctx)}
	resp := api.NodeJoinResponse_builder{}
	auto := s.autoAdopt(DomNode, hj, from)

	switch s.decide(js, hj) {
	case decCreate:
		added, err := s.makeRoom(ctx, from, s.waitingNodes())
		if err != nil {
			return nil, err
		}
		defer added()
		id := pdid.New(DomNode)
		alias := aliasFor(hj.GetHostname(), func(a string) bool {
			n, _ := s.ent(ctx).Node.Query().Where(node.AliasEQ(a), node.DateErasedIsNil()).Count(ctx)
			return n > 0
		})
		v, err := s.own(ctx).Node().Add(ctx, api.NodeAddRequest_builder{
			Id:             id.Bytes(),
			Alias:          alias,
			HardwareId:     strings.ToLower(hj.GetHardwareId()),
			Hostname:       hj.GetHostname(),
			State:          api.HostState_HOST_STATE_PENDING,
			Join:           s.joinRecord(hj, from, false),
			Network:        s.located(nil, req.GetInterfaces(), ""),
			Interfaces:     req.GetInterfaces(),
			ControlAddress: req.GetControlAddress(),
			DataAddress:    req.GetDataAddress(),
			Version:        hj.GetVersion(),
		}.Build())
		if err != nil {
			return nil, err
		}
		answer.Id = id.Bytes()
		answer.Alias = alias
		answer.Message = "waiting for adoption: shale node adopt @" + alias
		if auto {
			v, err = s.adoptNode(ctx, s.own(ctx), v, "", req.GetSinks(), req.GetDevices())
			if err != nil {
				return nil, err
			}
			answer.State = api.HostState_HOST_STATE_ADOPTED
			answer.Certificate = v.GetJoin().GetCertificate()
			answer.Message = ""
		}
	case decPending:
		answer.Id = js.id.Bytes()
		answer.Alias = row.Alias
		answer.Message = "waiting for adoption"
		answer.Rejoin = js.join.GetRejoin()
		rec, front := s.ask(js, hj, from, js.join.GetRejoin())
		patch := api.NodePatchRequest_builder{
			Ref:         api.NodeRef_builder{Id: js.id.Bytes()}.Build(),
			Join:        rec,
			DateUpdated: js.version,
		}
		if front {
			patch.Network = s.located(row.Network, req.GetInterfaces(), "")
			patch.Hostname = z.Ptr(hj.GetHostname())
			patch.Interfaces = req.GetInterfaces()
			patch.ControlAddress = z.Ptr(req.GetControlAddress())
			patch.DataAddress = z.Ptr(req.GetDataAddress())
			patch.Version = z.Ptr(hj.GetVersion())
		}
		v, err := s.own(ctx).Node().Patch(ctx, patch.Build())
		if err != nil {
			return nil, pollWrote(err, &answer)
		}
		if auto && front {
			v, err = s.adoptNode(ctx, s.own(ctx), v, "", req.GetSinks(), req.GetDevices())
			if err != nil {
				return nil, err
			}
			answer.State = api.HostState_HOST_STATE_ADOPTED
			answer.Certificate = v.GetJoin().GetCertificate()
			answer.Message = ""
		}
	case decIssued:
		answer.State = api.HostState_HOST_STATE_ADOPTED
		answer.Id = js.id.Bytes()
		answer.Alias = row.Alias
		answer.Certificate = certificateOf(js.join)
	case decRejoin:
		answer.Id = js.id.Bytes()
		answer.Alias = row.Alias
		answer.Rejoin = true
		answer.Message = "known host, new key: waiting for adoption"
		if s.readoptAuto() {
			rec := s.joinRecord(hj, from, true)
			pem, serial, exp, err := s.issue(ctx, rec, js.id, s.nodeNames(ctx, js.id, row.Alias, req.GetInterfaces(), req.GetDataAddress()))
			if err != nil {
				return nil, err
			}
			rec.SetCertificate(pem)
			if _, err := s.own(ctx).Node().Patch(ctx, api.NodePatchRequest_builder{
				Ref:             api.NodeRef_builder{Id: js.id.Bytes()}.Build(),
				Join:            rec,
				CertSerial:      z.Ptr(serial),
				DateCertExpired: timestamppb.New(exp),
				Interfaces:      req.GetInterfaces(),
				ControlAddress:  z.Ptr(req.GetControlAddress()),
				DataAddress:     z.Ptr(req.GetDataAddress()),
				Version:         z.Ptr(hj.GetVersion()),
				DateUpdated:     js.version,
			}.Build()); err != nil {
				return nil, pollWrote(err, &answer)
			}
			answer.State = api.HostState_HOST_STATE_ADOPTED
			answer.Certificate = pem
			answer.Message = ""
		} else {
			rec, _ := s.ask(js, hj, from, true)
			if _, err := s.own(ctx).Node().Patch(ctx, api.NodePatchRequest_builder{
				Ref:         api.NodeRef_builder{Id: js.id.Bytes()}.Build(),
				Join:        rec,
				DateUpdated: js.version,
			}.Build()); err != nil {
				return nil, pollWrote(err, &answer)
			}
		}
	}

	if answer.State == api.HostState_HOST_STATE_ADOPTED {
		keys, err := s.d.Keys.Public(ctx)
		if err != nil {
			return nil, err
		}
		resp.Keys = keys
	}
	resp.Answer = answer.Build()

	return resp.Build(), nil
}

// adoptNode issues the certificate, marks the node adopted, and registers
// the sinks and devices it reported.
func (s Core) adoptNode(ctx context.Context, srv api.Server, n *api.Node, alias string, sinks []*api.SinkReport, devices []*api.DeviceReport) (*api.Node, error) {
	rec := n.GetJoin()
	if rec == nil || len(rec.GetCsr()) == 0 {
		return nil, failed("this node has no pending join request")
	}
	id := mustId(n.GetId())
	if alias == "" {
		alias = n.GetAlias()
	}
	pem, serial, exp, err := s.issue(ctx, rec, id, s.nodeNames(ctx, id, alias, n.GetInterfaces(), n.GetDataAddress()))
	if err != nil {
		return nil, err
	}
	adopted(rec, pem)

	now := s.d.now()
	v, err := srv.Node().Patch(ctx, api.NodePatchRequest_builder{
		Ref:              api.NodeRef_builder{Id: n.GetId()}.Build(),
		Alias:            z.Ptr(alias),
		State:            z.Ptr(api.HostState_HOST_STATE_ADOPTED),
		Join:             rec,
		CertSerial:       z.Ptr(serial),
		DateAdopted:      timestamppb.New(now),
		DateCertExpired:  timestamppb.New(exp),
		DateSeen:         timestamppb.New(now),
		DateUpdatedForce: z.Ptr(true),
	}.Build())
	if err != nil {
		return nil, err
	}

	if _, err := s.registerSinks(ctx, srv, id, devices, sinks); err != nil {
		return nil, err
	}

	return v, nil
}

func (s coreNode) Adopt(ctx context.Context, req *api.NodeAdoptRequest) (*api.Node, error) {
	if _, err := actor(ctx); err != nil {
		return nil, err
	}
	n, err := s.NodeServiceServer.Get(ctx, api.NodeGetRequest_builder{
		Ref: req.GetRef(),
	}.Build())
	if err != nil {
		return nil, err
	}

	asked, err := adoptedFor(n.GetJoin(), req.GetKeyFingerprint())
	if err != nil {
		return nil, err
	}
	n.SetJoin(asked)

	var out *api.Node
	err = s.tx(ctx, func(ctx context.Context, nx api.Server) error {
		v, err := s.adoptNode(ctx, nx, n, strings.TrimSpace(req.GetAlias()), nil, nil)
		out = v

		return err
	})
	if err != nil {
		return nil, err
	}

	return out, nil
}

func (s coreNode) RenewCertificate(ctx context.Context, req *api.NodeRenewCertificateRequest) (*api.NodeRenewCertificateResponse, error) {
	f, err := actor(ctx)
	if err != nil {
		return nil, err
	}
	if kindOf(f.Actor) != DomNode {
		return nil, status.Error(codes.PermissionDenied, "only a node renews its own certificate")
	}
	if _, err := x509.ParseCertificateRequest(req.GetCsr()); err != nil {
		return nil, invalid("csr", err.Error())
	}
	n, err := s.own(ctx).Node().Get(ctx, api.NodeGetRequest_builder{Ref: api.NodeRef_builder{Id: f.Actor.Bytes()}.Build()}.Build())
	if err != nil {
		return nil, err
	}
	rec := n.GetJoin()
	if rec == nil {
		rec = &api.HostJoin{}
	}
	if err := renewed(rec, req.GetCsr()); err != nil {
		return nil, err
	}
	pem, serial, exp, err := s.issue(ctx, rec, f.Actor, s.nodeNames(ctx, f.Actor, n.GetAlias(), n.GetInterfaces(), n.GetDataAddress()))
	if err != nil {
		return nil, err
	}
	rec.SetCertificate(pem)
	if _, err := s.own(ctx).Node().Patch(ctx, api.NodePatchRequest_builder{
		Ref:              api.NodeRef_builder{Id: n.GetId()}.Build(),
		Join:             rec,
		CertSerial:       z.Ptr(serial),
		DateCertExpired:  timestamppb.New(exp),
		DateUpdatedForce: z.Ptr(true),
	}.Build()); err != nil {
		return nil, err
	}

	return api.NodeRenewCertificateResponse_builder{Certificate: pem, CaBundle: s.bundle(ctx)}.Build(), nil
}

func (s coreNode) Heartbeat(ctx context.Context, req *api.NodeHeartbeatRequest) (*api.NodeHeartbeatResponse, error) {
	f, err := actor(ctx)
	if err != nil {
		return nil, err
	}
	if kindOf(f.Actor) != DomNode {
		return nil, status.Error(codes.PermissionDenied, "only a node heartbeats")
	}

	n, err := s.own(ctx).Node().Get(ctx, api.NodeGetRequest_builder{
		Ref: api.NodeRef_builder{Id: f.Actor.Bytes()}.Build(),
	}.Build())
	if err != nil {
		return nil, err
	}
	if n.GetState() != api.HostState_HOST_STATE_ADOPTED {
		return nil, status.Error(codes.PermissionDenied, "this node is not adopted")
	}
	if err := validateNodeAddresses(req.GetInterfaces(), req.GetControlAddress(), req.GetDataAddress()); err != nil {
		return nil, err
	}

	now := s.d.now()
	patch := api.NodePatchRequest_builder{
		Ref:      api.NodeRef_builder{Id: n.GetId()}.Build(),
		DateSeen: timestamppb.New(now),
		KeyIds:   req.GetKeyIds(),
		CaHash:   z.Ptr(req.GetCaHash()),
		Version:  z.Ptr(req.GetVersion()),
		Status: api.NodeStatus_builder{
			DateReported:    timestamppb.New(now),
			Sinks:           int32(len(req.GetSinks())),
			Devices:         int32(len(req.GetDevices())),
			UploadsInFlight: req.GetUploadsInFlight(),
			IndexLaminae:    req.GetIndexLaminae(),
			Warnings:        req.GetWarnings(),
		}.Build(),
		Network:          s.located(n.GetNetwork(), said(req.GetInterfaces(), n.GetInterfaces()), observed(ctx)),
		DateUpdatedForce: z.Ptr(true),
	}
	if len(req.GetInterfaces()) > 0 {
		patch.Interfaces = req.GetInterfaces()
	}
	if addr := req.GetControlAddress(); addr != "" {
		// The CP dials the control API on the cluster-facing IP the node
		// came from, never through the resolver (§34.10): a node reports
		// the port it bound, on whatever interface it listens on.
		if host, port, err := net.SplitHostPort(addr); err == nil && (host == "" || host == "0.0.0.0" || host == "::") {
			if p, ok := peerAddr(ctx); ok {
				addr = net.JoinHostPort(p, port)
			}
		}
		patch.ControlAddress = z.Ptr(addr)
	}
	if req.GetDataAddress() != "" {
		patch.DataAddress = z.Ptr(req.GetDataAddress())
	}
	if _, err := s.own(ctx).Node().Patch(ctx, patch.Build()); err != nil {
		return nil, err
	}

	var answers []*api.SinkAnswer
	err = s.ownTx(ctx, func(ctx context.Context, own api.Server) error {
		vs, err := s.registerSinks(ctx, own, f.Actor, req.GetDevices(), req.GetSinks())
		answers = vs

		return err
	})
	if err != nil {
		return nil, err
	}

	resp := api.NodeHeartbeatResponse_builder{Sinks: answers}
	if exp := n.GetDateCertExpired(); exp != nil && now.After(renewAt(n.GetDateAdopted(), exp)) {
		resp.RenewCertificate = true
	}
	if !resp.RenewCertificate && firstSeen(n) && !certCoversAddresses(certificateOf(n.GetJoin()), req.GetInterfaces()) {
		resp.RenewCertificate = true
	}
	if !resp.RenewCertificate && s.outdated(ctx, NodeAddresses{Id: f.Actor, Alias: n.GetAlias()}, certificateOf(n.GetJoin())) {
		resp.RenewCertificate = true
	}
	if !resp.RenewCertificate && s.renewForCa(ctx, req.GetCaHash(), certificateOf(n.GetJoin())) {
		resp.RenewCertificate = true
	}

	return resp.Build(), nil
}

// firstSeen says whether a node has not been heard since it was adopted:
// adoption stamps both dates with the one time.
func firstSeen(n *api.Node) bool {
	return n.HasDateSeen() && n.HasDateAdopted() && !n.GetDateSeen().AsTime().After(n.GetDateAdopted().AsTime())
}

func (s coreNode) Resolve(ctx context.Context, req *api.NodeResolveRequest) (*api.NodeResolveResponse, error) {
	if _, err := actor(ctx); err != nil {
		return nil, err
	}
	n, err := s.NodeServiceServer.Get(ctx, api.NodeGetRequest_builder{Ref: req.GetRef()}.Build())
	if err != nil {
		return nil, err
	}
	_, _, _, address, err := s.policies(ctx)
	if err != nil {
		return nil, err
	}
	from := req.GetFrom()
	if from == "" {
		from, _ = peerAddr(ctx)
	}

	return api.NodeResolveResponse_builder{Endpoints: forProtocol(s.nodeEndpoints(NodeAddresses{
		Id: mustId(n.GetId()), Alias: n.GetAlias(), Interfaces: n.GetInterfaces(), DataAddress: n.GetDataAddress(), Dev: s.d.Dev,
	}, from, address), req.GetProtocol())}.Build(), nil
}

// ---- Relay -------------------------------------------------------------

type coreRelay struct {
	Core
	api.RelayServiceServer
}

func (s Core) Relay() api.RelayServiceServer {
	return coreRelay{s, s.Next().Relay()}
}

func (s Core) relayNames(ctx context.Context, id pdid.Id, alias string, ifs []*api.HostInterface, ingest, whep string) pki.Names {
	_, _, _, address, _ := s.policies(ctx)
	dns, ips := NamesFor(NodeAddresses{Id: id, Alias: alias, Interfaces: ifs, DataAddress: ingest}, address)
	if host, _ := splitAddr(whep); host != "" {
		dns2, ips2 := NamesFor(NodeAddresses{Id: id, Alias: alias, DataAddress: whep}, nil)
		dns = append(dns, dns2...)
		ips = append(ips, ips2...)
	}

	return pki.Names{DNS: dns, IPs: ips}
}

func (s coreRelay) Join(ctx context.Context, req *api.RelayJoinRequest) (*api.RelayJoinResponse, error) {
	from, err := s.joinFrom(ctx)
	if err != nil {
		return nil, err
	}
	hj := req.GetHost()
	if err := validateJoin(hj); err != nil {
		return nil, err
	}
	if err := validateRelayAddresses(req.GetInterfaces(), req.GetIngestAddress(), req.GetWhepAddress()); err != nil {
		return nil, err
	}

	return polled(s.Core, "relay", func() (*api.RelayJoinResponse, error) {
		return s.join(ctx, req, from)
	}, func(a *api.JoinAnswer) *api.RelayJoinResponse {
		return api.RelayJoinResponse_builder{Answer: a}.Build()
	})
}

// join is one poll of Join, as a producer's is.
func (s coreRelay) join(ctx context.Context, req *api.RelayJoinRequest, from string) (*api.RelayJoinResponse, error) {
	hj := req.GetHost()
	row, err := s.ent(ctx).Relay.Query().
		Where(relay.HardwareIdEQ(strings.ToLower(hj.GetHardwareId())), relay.DateErasedIsNil()).
		First(ctx)
	if err != nil && !ent.IsNotFound(err) {
		return nil, err
	}
	if s.d.joinHeld != nil {
		s.d.joinHeld(ctx)
	}
	var js *joinState
	if row != nil {
		js = &joinState{id: pdid.Id(row.Id), state: api.HostState(row.State), join: row.Join, certSerial: row.CertSerial, version: timestamppb.New(row.DateUpdated)}
	}

	answer := api.JoinAnswer_builder{State: api.HostState_HOST_STATE_PENDING, CaBundle: s.bundle(ctx)}
	resp := api.RelayJoinResponse_builder{}
	auto := s.autoAdopt(DomRelay, hj, from)

	switch s.decide(js, hj) {
	case decCreate:
		added, err := s.makeRoom(ctx, from, s.waitingRelays())
		if err != nil {
			return nil, err
		}
		defer added()
		id := pdid.New(DomRelay)
		alias := aliasFor(hj.GetHostname(), func(a string) bool {
			n, _ := s.ent(ctx).Relay.Query().Where(relay.AliasEQ(a), relay.DateErasedIsNil()).Count(ctx)
			return n > 0
		})
		v, err := s.own(ctx).Relay().Add(ctx, api.RelayAddRequest_builder{
			Id:            id.Bytes(),
			Alias:         alias,
			HardwareId:    strings.ToLower(hj.GetHardwareId()),
			Hostname:      hj.GetHostname(),
			State:         api.HostState_HOST_STATE_PENDING,
			Join:          s.joinRecord(hj, from, false),
			Network:       s.located(nil, req.GetInterfaces(), ""),
			Interfaces:    req.GetInterfaces(),
			IngestAddress: req.GetIngestAddress(),
			WhepAddress:   req.GetWhepAddress(),
			Version:       hj.GetVersion(),
		}.Build())
		if err != nil {
			return nil, err
		}
		answer.Id = id.Bytes()
		answer.Alias = alias
		answer.Message = "waiting for adoption: shale relay adopt @" + alias
		if auto {
			v, err = s.adoptRelay(ctx, s.own(ctx), v, "")
			if err != nil {
				return nil, err
			}
			answer.State = api.HostState_HOST_STATE_ADOPTED
			answer.Certificate = v.GetJoin().GetCertificate()
			answer.Message = ""
		}
	case decPending:
		answer.Id = js.id.Bytes()
		answer.Alias = row.Alias
		answer.Message = "waiting for adoption"
		rec, front := s.ask(js, hj, from, js.join.GetRejoin())
		patch := api.RelayPatchRequest_builder{
			Ref:         api.RelayRef_builder{Id: js.id.Bytes()}.Build(),
			Join:        rec,
			DateUpdated: js.version,
		}
		if front {
			patch.Network = s.located(row.Network, req.GetInterfaces(), "")
			patch.Hostname = z.Ptr(hj.GetHostname())
			patch.Interfaces = req.GetInterfaces()
			patch.IngestAddress = z.Ptr(req.GetIngestAddress())
			patch.WhepAddress = z.Ptr(req.GetWhepAddress())
			patch.Version = z.Ptr(hj.GetVersion())
		}
		v, err := s.own(ctx).Relay().Patch(ctx, patch.Build())
		if err != nil {
			return nil, pollWrote(err, &answer)
		}
		if auto && front {
			v, err = s.adoptRelay(ctx, s.own(ctx), v, "")
			if err != nil {
				return nil, err
			}
			answer.State = api.HostState_HOST_STATE_ADOPTED
			answer.Certificate = v.GetJoin().GetCertificate()
			answer.Message = ""
		}
	case decIssued:
		answer.State = api.HostState_HOST_STATE_ADOPTED
		answer.Id = js.id.Bytes()
		answer.Alias = row.Alias
		answer.Certificate = certificateOf(js.join)
	case decRejoin:
		answer.Id = js.id.Bytes()
		answer.Alias = row.Alias
		answer.Rejoin = true
		answer.Message = "known host, new key: waiting for adoption"
		if s.readoptAuto() {
			rec := s.joinRecord(hj, from, true)
			pem, serial, exp, err := s.issue(ctx, rec, js.id, s.relayNames(ctx, js.id, row.Alias, req.GetInterfaces(), req.GetIngestAddress(), req.GetWhepAddress()))
			if err != nil {
				return nil, err
			}
			rec.SetCertificate(pem)
			if _, err := s.own(ctx).Relay().Patch(ctx, api.RelayPatchRequest_builder{
				Ref:             api.RelayRef_builder{Id: js.id.Bytes()}.Build(),
				Join:            rec,
				CertSerial:      z.Ptr(serial),
				DateCertExpired: timestamppb.New(exp),
				Interfaces:      req.GetInterfaces(),
				IngestAddress:   z.Ptr(req.GetIngestAddress()),
				WhepAddress:     z.Ptr(req.GetWhepAddress()),
				DateUpdated:     js.version,
			}.Build()); err != nil {
				return nil, pollWrote(err, &answer)
			}
			answer.State = api.HostState_HOST_STATE_ADOPTED
			answer.Certificate = pem
			answer.Message = ""
		} else {
			rec, _ := s.ask(js, hj, from, true)
			if _, err := s.own(ctx).Relay().Patch(ctx, api.RelayPatchRequest_builder{
				Ref:         api.RelayRef_builder{Id: js.id.Bytes()}.Build(),
				Join:        rec,
				DateUpdated: js.version,
			}.Build()); err != nil {
				return nil, pollWrote(err, &answer)
			}
		}
	}

	if answer.State == api.HostState_HOST_STATE_ADOPTED {
		keys, err := s.d.Keys.Public(ctx)
		if err != nil {
			return nil, err
		}
		resp.Keys = keys
	}
	resp.Answer = answer.Build()

	return resp.Build(), nil
}

func (s Core) adoptRelay(ctx context.Context, srv api.Server, r *api.Relay, alias string) (*api.Relay, error) {
	rec := r.GetJoin()
	if rec == nil || len(rec.GetCsr()) == 0 {
		return nil, failed("this relay has no pending join request")
	}
	id := mustId(r.GetId())
	if alias == "" {
		alias = r.GetAlias()
	}
	pem, serial, exp, err := s.issue(ctx, rec, id, s.relayNames(ctx, id, alias, r.GetInterfaces(), r.GetIngestAddress(), r.GetWhepAddress()))
	if err != nil {
		return nil, err
	}
	adopted(rec, pem)
	now := s.d.now()

	return srv.Relay().Patch(ctx, api.RelayPatchRequest_builder{
		Ref:              api.RelayRef_builder{Id: r.GetId()}.Build(),
		Alias:            z.Ptr(alias),
		State:            z.Ptr(api.HostState_HOST_STATE_ADOPTED),
		Join:             rec,
		CertSerial:       z.Ptr(serial),
		DateAdopted:      timestamppb.New(now),
		DateCertExpired:  timestamppb.New(exp),
		DateSeen:         timestamppb.New(now),
		DateUpdatedForce: z.Ptr(true),
	}.Build())
}

func (s coreRelay) Adopt(ctx context.Context, req *api.RelayAdoptRequest) (*api.Relay, error) {
	if _, err := actor(ctx); err != nil {
		return nil, err
	}
	r, err := s.RelayServiceServer.Get(ctx, api.RelayGetRequest_builder{Ref: req.GetRef()}.Build())
	if err != nil {
		return nil, err
	}
	asked, err := adoptedFor(r.GetJoin(), req.GetKeyFingerprint())
	if err != nil {
		return nil, err
	}
	r.SetJoin(asked)

	return s.adoptRelay(ctx, s.Next(), r, strings.TrimSpace(req.GetAlias()))
}

func (s coreRelay) RenewCertificate(ctx context.Context, req *api.RelayRenewCertificateRequest) (*api.RelayRenewCertificateResponse, error) {
	f, err := actor(ctx)
	if err != nil {
		return nil, err
	}
	if kindOf(f.Actor) != DomRelay {
		return nil, status.Error(codes.PermissionDenied, "only a relay renews its own certificate")
	}
	if _, err := x509.ParseCertificateRequest(req.GetCsr()); err != nil {
		return nil, invalid("csr", err.Error())
	}
	r, err := s.own(ctx).Relay().Get(ctx, api.RelayGetRequest_builder{Ref: api.RelayRef_builder{Id: f.Actor.Bytes()}.Build()}.Build())
	if err != nil {
		return nil, err
	}
	rec := r.GetJoin()
	if rec == nil {
		rec = &api.HostJoin{}
	}
	if err := renewed(rec, req.GetCsr()); err != nil {
		return nil, err
	}
	pem, serial, exp, err := s.issue(ctx, rec, f.Actor, s.relayNames(ctx, f.Actor, r.GetAlias(), r.GetInterfaces(), r.GetIngestAddress(), r.GetWhepAddress()))
	if err != nil {
		return nil, err
	}
	rec.SetCertificate(pem)
	if _, err := s.own(ctx).Relay().Patch(ctx, api.RelayPatchRequest_builder{
		Ref:              api.RelayRef_builder{Id: r.GetId()}.Build(),
		Join:             rec,
		CertSerial:       z.Ptr(serial),
		DateCertExpired:  timestamppb.New(exp),
		DateUpdatedForce: z.Ptr(true),
	}.Build()); err != nil {
		return nil, err
	}

	return api.RelayRenewCertificateResponse_builder{Certificate: pem, CaBundle: s.bundle(ctx)}.Build(), nil
}

func (s coreRelay) Heartbeat(ctx context.Context, req *api.RelayHeartbeatRequest) (*api.RelayHeartbeatResponse, error) {
	f, err := actor(ctx)
	if err != nil {
		return nil, err
	}
	if kindOf(f.Actor) != DomRelay {
		return nil, status.Error(codes.PermissionDenied, "only a relay heartbeats")
	}
	r, err := s.own(ctx).Relay().Get(ctx, api.RelayGetRequest_builder{Ref: api.RelayRef_builder{Id: f.Actor.Bytes()}.Build()}.Build())
	if err != nil {
		return nil, err
	}
	now := s.d.now()
	st := req.GetStatus()
	if st == nil {
		st = &api.RelayStatus{}
	}
	st.SetDateReported(timestamppb.New(now))
	if err := validateRelayAddresses(req.GetInterfaces(), req.GetIngestAddress(), req.GetWhepAddress()); err != nil {
		return nil, err
	}
	patch := api.RelayPatchRequest_builder{
		Ref:              api.RelayRef_builder{Id: r.GetId()}.Build(),
		DateSeen:         timestamppb.New(now),
		KeyIds:           req.GetKeyIds(),
		CaHash:           z.Ptr(req.GetCaHash()),
		Version:          z.Ptr(req.GetVersion()),
		Status:           st,
		Network:          s.located(r.GetNetwork(), said(req.GetInterfaces(), r.GetInterfaces()), observed(ctx)),
		DateUpdatedForce: z.Ptr(true),
	}
	if len(req.GetInterfaces()) > 0 {
		patch.Interfaces = req.GetInterfaces()
	}
	if req.GetIngestAddress() != "" {
		patch.IngestAddress = z.Ptr(req.GetIngestAddress())
	}
	if req.GetWhepAddress() != "" {
		patch.WhepAddress = z.Ptr(req.GetWhepAddress())
	}
	if _, err := s.own(ctx).Relay().Patch(ctx, patch.Build()); err != nil {
		return nil, err
	}
	resp := api.RelayHeartbeatResponse_builder{}
	if exp := r.GetDateCertExpired(); exp != nil && now.After(renewAt(r.GetDateAdopted(), exp)) {
		resp.RenewCertificate = true
	}
	if !resp.RenewCertificate && s.outdated(ctx, NodeAddresses{Id: f.Actor, Alias: r.GetAlias()}, certificateOf(r.GetJoin())) {
		resp.RenewCertificate = true
	}
	if !resp.RenewCertificate && s.renewForCa(ctx, req.GetCaHash(), certificateOf(r.GetJoin())) {
		resp.RenewCertificate = true
	}

	return resp.Build(), nil
}

func (s coreRelay) Assign(ctx context.Context, req *api.RelayAssignRequest) (*api.Relay, error) {
	if _, err := actor(ctx); err != nil {
		return nil, err
	}
	r, err := s.RelayServiceServer.Get(ctx, api.RelayGetRequest_builder{Ref: req.GetRef()}.Build())
	if err != nil {
		return nil, err
	}
	p, err := s.own(ctx).Producer().Get(ctx, api.ProducerGetRequest_builder{Ref: req.GetProducer()}.Build())
	if err != nil {
		return nil, err
	}
	if _, err := s.own(ctx).Producer().Patch(ctx, api.ProducerPatchRequest_builder{
		Ref:              api.ProducerRef_builder{Id: p.GetId()}.Build(),
		Relay:            api.RelayRef_builder{Id: r.GetId()}.Build(),
		RelayPinned:      z.Ptr(true),
		DateUpdatedForce: z.Ptr(true),
	}.Build()); err != nil {
		return nil, err
	}

	return r, nil
}

// tenantName is the alias of a tenant by id, for messages.
func (s Core) tenantName(ctx context.Context, id pdid.Id) string {
	t, err := s.ent(ctx).Tenant.Query().Where(tenant.IdEQ(id.Uuid())).Only(ctx)
	if err != nil {
		return id.String()
	}

	return t.Alias
}
