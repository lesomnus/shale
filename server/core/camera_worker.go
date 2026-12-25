package core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"strings"
	"time"

	"github.com/lesomnus/payday/pdid"
	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/ent"
	"github.com/lesomnus/shale/internal/ent/cameraworker"
	"github.com/lesomnus/shale/internal/pki"
	"github.com/lesomnus/z"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type coreCameraWorker struct {
	Core
	api.CameraWorkerServiceServer
}

func (s Core) CameraWorker() api.CameraWorkerServiceServer {
	return coreCameraWorker{s, s.Next().CameraWorker()}
}

func (s Core) issueWorker(ctx context.Context, hj *api.HostJoin, id pdid.Id) ([]byte, string, time.Time, error) {
	ca, err := s.issuer(ctx)
	if err != nil {
		return nil, "", time.Time{}, err
	}
	c, err := ca.IssueClientHost(hj.GetCsr(), id, s.d.now())
	if err != nil {
		return nil, "", time.Time{}, err
	}
	return pki.EncodeCerts(c), pki.Serial(c), c.NotAfter, nil
}

func csrKey(csr []byte) (string, error) {
	r, err := x509.ParseCertificateRequest(csr)
	if err != nil {
		return "", invalid("csr", "invalid certificate request")
	}
	if err := r.CheckSignature(); err != nil {
		return "", invalid("csr", "invalid certificate request signature")
	}
	h := sha256.Sum256(r.RawSubjectPublicKeyInfo)
	return "sha256:" + hex.EncodeToString(h[:]), nil
}

// cameraWorkerActor rechecks even an already-open long poll against current CP
// state. The original frame row is the certificate authenticated at RPC entry.
func (s Core) cameraWorkerActor(ctx context.Context) (*api.CameraWorker, error) {
	f, err := actor(ctx)
	if err != nil {
		return nil, err
	}
	if kindOf(f.Actor) != DomCameraWorker {
		return nil, denied("camera worker", "an adopted worker is required")
	}
	prior, ok := f.Row.(*api.CameraWorker)
	if !ok || !bytes.Equal(prior.GetId(), f.Actor.Bytes()) {
		return nil, denied("camera worker", "worker identity was not resolved")
	}
	current, err := s.own(ctx).CameraWorker().Get(ctx, api.CameraWorkerGetRequest_builder{Ref: api.CameraWorkerRef_builder{Id: f.Actor.Bytes()}.Build()}.Build())
	if err != nil {
		return nil, err
	}
	if current.GetState() != api.HostState_HOST_STATE_ADOPTED || current.GetCertSerial() == "" || current.GetCertSerial() != prior.GetCertSerial() || !bytes.Equal(current.GetTenant().GetId(), f.Tenant.Bytes()) {
		return nil, denied("camera worker", "worker adoption or certificate was revoked")
	}
	if current.GetDateCertExpired() == nil || !current.GetDateCertExpired().AsTime().After(s.d.now()) {
		return nil, denied("camera worker", "worker certificate expired; use public same-key bootstrap")
	}
	return current, nil
}

func (s coreCameraWorker) Adopt(ctx context.Context, r *api.CameraWorkerAdoptRequest) (*api.CameraWorker, error) {
	if err := cameraMessage(r); err != nil {
		return nil, err
	}
	if _, err := cameraOperator(ctx); err != nil {
		return nil, err
	}
	var out *api.CameraWorker
	err := s.tx(ctx, func(ctx context.Context, nx api.Server) error {
		w, err := nx.CameraWorker().Get(ctx, api.CameraWorkerGetRequest_builder{Ref: r.GetRef()}.Build())
		if err != nil {
			return err
		}
		var site *api.SiteRef
		if r.GetSite() != nil {
			v, err := nx.Site().Get(ctx, api.SiteGetRequest_builder{Ref: r.GetSite()}.Build())
			if err != nil {
				return err
			}
			if !bytes.Equal(w.GetTenant().GetId(), v.GetTenant().GetId()) {
				return denied("worker adopt", "site belongs to another tenant")
			}
			site = cameraSite(v)
		}
		if w.GetDateAdopted() != nil && !bytes.Equal(w.GetSite().GetId(), site.GetId()) {
			return failed("an adopted worker site is fixed; approve a replacement identity for another site")
		}
		if len(w.GetJoin().GetCsr()) == 0 {
			return failed("this worker has no pending join request")
		}
		asked, err := adoptedFor(w.GetJoin(), r.GetKeyFingerprint())
		if err != nil {
			return err
		}
		rec := proto.Clone(asked).(*api.HostJoin)
		key, err := csrKey(rec.GetCsr())
		if err != nil {
			return err
		}
		cert, serial, exp, err := s.issueWorker(ctx, rec, mustId(w.GetId()))
		if err != nil {
			return err
		}
		adopted(rec, cert)
		patch := api.CameraWorkerPatchRequest_builder{Ref: api.CameraWorkerRef_builder{Id: w.GetId()}.Build(), State: z.Ptr(api.HostState_HOST_STATE_ADOPTED), Join: rec, CertSerial: z.Ptr(serial), DateAdopted: timestamppb.New(s.d.now()), DateCertIssued: timestamppb.New(s.d.now()), DateCertExpired: timestamppb.New(exp), DateUpdated: w.GetDateUpdated(), ApprovedKeyFingerprint: z.Ptr(key), Certificate: cert}
		if site != nil {
			patch.Site = site
		} else {
			patch.SiteNull = z.Ptr(true)
		}
		if a := strings.TrimSpace(r.GetAlias()); a != "" {
			patch.Alias = z.Ptr(a)
		}
		if _, err = nx.CameraWorker().Patch(ctx, patch.Build()); err != nil {
			return err
		}
		out, err = nx.CameraWorker().Get(ctx, api.CameraWorkerGetRequest_builder{Ref: api.CameraWorkerRef_builder{Id: w.GetId()}.Build()}.Build())
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (s coreCameraWorker) Heartbeat(ctx context.Context, r *api.CameraWorkerHeartbeatRequest) (*api.CameraWorkerHeartbeatResponse, error) {
	w, err := s.cameraWorkerActor(ctx)
	if err != nil {
		return nil, err
	}
	if len(r.GetVersion()) > 256 || strings.ContainsFunc(r.GetVersion(), unprintable) {
		return nil, invalid("version", "a bounded printable version is required")
	}
	now := s.d.now()
	if len(r.GetCaHash()) > 128 || strings.ContainsFunc(r.GetCaHash(), unprintable) {
		return nil, invalid("ca_hash", "a bounded printable hash is required")
	}
	ifs := s.reported(r.GetInterfaces())
	_, err = s.own(ctx).CameraWorker().Patch(ctx, api.CameraWorkerPatchRequest_builder{Ref: api.CameraWorkerRef_builder{Id: w.GetId()}.Build(), DateSeen: timestamppb.New(now), Version: z.Ptr(r.GetVersion()), CaHash: z.Ptr(r.GetCaHash()), Interfaces: changed(w.GetInterfaces(), ifs), Network: s.located(w.GetNetwork(), said(ifs, w.GetInterfaces()), observed(ctx)), DateUpdatedForce: z.Ptr(true)}.Build())
	if err != nil {
		return nil, err
	}
	renew := w.GetDateCertExpired() != nil && now.After(renewAt(w.GetDateCertIssued(), w.GetDateCertExpired()))
	// The CA set asks too (§33.5): another bundle, or a certificate from the
	// CA a rollover replaces.
	renew = renew || s.renewForCa(ctx, r.GetCaHash(), w.GetCertificate())
	return api.CameraWorkerHeartbeatResponse_builder{RenewCertificate: renew}.Build(), nil
}

func (s coreCameraWorker) Revoke(ctx context.Context, r *api.CameraWorkerRevokeRequest) (*api.CameraWorker, error) {
	if err := cameraMessage(r); err != nil {
		return nil, err
	}
	if _, err := cameraOperator(ctx); err != nil {
		return nil, err
	}
	var out *api.CameraWorker
	err := s.tx(ctx, func(ctx context.Context, nx api.Server) error {
		w, err := nx.CameraWorker().Get(ctx, api.CameraWorkerGetRequest_builder{Ref: r.GetRef()}.Build())
		if err != nil {
			return err
		}
		// Held and read again before it is patched with the version read:
		// the worker's heartbeat writes it outside any transaction.
		if err := New(nx, s.d).cameraLockWorker(ctx, w.GetId()); err != nil {
			return err
		}
		w, err = nx.CameraWorker().Get(ctx, api.CameraWorkerGetRequest_builder{Ref: api.CameraWorkerRef_builder{Id: w.GetId()}.Build()}.Build())
		if err != nil {
			return err
		}
		if err := cameraVersion(r.GetExpectedVersion(), w.GetDateUpdated()); err != nil {
			return err
		}
		if _, err := nx.CameraWorker().Patch(ctx, api.CameraWorkerPatchRequest_builder{Ref: r.GetRef(), State: z.Ptr(api.HostState_HOST_STATE_PENDING), CertSerial: z.Ptr(""), DateUpdated: w.GetDateUpdated()}.Build()); err != nil {
			return err
		}
		if _, err := nx.CameraWorker().Erase(ctx, r.GetRef()); err != nil {
			return err
		}
		out = proto.Clone(w).(*api.CameraWorker)
		out.SetState(api.HostState_HOST_STATE_PENDING)
		out.SetCertSerial("")
		out.SetDateErased(timestamppb.New(s.d.now()))
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (s coreCameraWorker) Join(ctx context.Context, req *api.CameraWorkerJoinRequest) (*api.CameraWorkerJoinResponse, error) {
	from, err := s.joinFrom(ctx)
	if err != nil {
		return nil, err
	}
	hj := req.GetHost()
	if err := validateJoin(hj); err != nil {
		return nil, err
	}
	key, err := csrKey(hj.GetCsr())
	if err != nil {
		return nil, err
	}
	hj = proto.Clone(hj).(*api.HostJoin)
	hj.SetKeyFingerprint(key[:23]) // Same display fingerprint as HostKey.Fingerprint.

	t, err := s.tenantFor(ctx, req.GetTenant())
	if err != nil {
		return nil, err
	}
	tid := mustId(t.GetId())

	ifs := s.reported(req.GetInterfaces())

	return polled(s.Core, "camera worker", func() (*api.CameraWorkerJoinResponse, error) {
		return s.join(ctx, hj, ifs, key, from, tid)
	}, func(a *api.JoinAnswer) *api.CameraWorkerJoinResponse {
		return api.CameraWorkerJoinResponse_builder{Answer: a}.Build()
	})
}

// join is one poll of Join, as a producer's is (host.go).
func (s coreCameraWorker) join(ctx context.Context, hj *api.HostJoin, ifs []*api.HostInterface, key, from string, tid pdid.Id) (*api.CameraWorkerJoinResponse, error) {
	row, err := s.ent(ctx).CameraWorker.Query().
		Where(cameraworker.HardwareIdEQ(strings.ToLower(hj.GetHardwareId())), cameraworker.TenantIdEQ(tid.Uuid()), cameraworker.DateErasedIsNil()).
		First(ctx)
	if err != nil && !ent.IsNotFound(err) {
		return nil, err
	}
	if s.d.joinHeld != nil {
		s.d.joinHeld(ctx)
	}
	// A pending new-key request never replaces the currently approved public
	// certificate or blocks recovery of that approved key.
	if row != nil && api.HostState(row.State) == api.HostState_HOST_STATE_ADOPTED && row.ApprovedKeyFingerprint == key {
		return s.resumeApprovedWorker(ctx, pdid.Id(row.Id), hj, key, from)
	}
	var js *joinState
	if row != nil {
		js = &joinState{id: pdid.Id(row.Id), state: api.HostState(row.State), join: row.Join, certSerial: row.CertSerial, version: timestamppb.New(row.DateUpdated)}
	}

	answer := api.JoinAnswer_builder{State: api.HostState_HOST_STATE_PENDING, CaBundle: s.bundle(ctx)}
	decision := s.decide(js, hj)
	if row != nil && api.HostState(row.State) == api.HostState_HOST_STATE_ADOPTED {
		decision = decRejoin
	}
	switch decision {
	case decCreate:
		added, err := s.makeRoom(ctx, from, s.waitingCameraWorkers())
		if err != nil {
			return nil, err
		}
		defer added()
		id := pdid.New(DomCameraWorker)
		alias := aliasFor(hj.GetHostname(), func(a string) bool {
			n, _ := s.ent(ctx).CameraWorker.Query().Where(cameraworker.AliasEQ(a), cameraworker.TenantIdEQ(tid.Uuid()), cameraworker.DateErasedIsNil()).Count(ctx)
			return n > 0
		})
		if _, err := s.own(ctx).CameraWorker().Add(ctx, api.CameraWorkerAddRequest_builder{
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
		answer.Message = "waiting for adoption: shale camera-worker adopt @" + alias
	case decPending:
		answer.Id = js.id.Bytes()
		answer.Alias = row.Alias
		answer.Message = "waiting for adoption"
		rec, front := s.ask(js, hj, from, js.join.GetRejoin())
		patch := api.CameraWorkerPatchRequest_builder{
			Ref:         api.CameraWorkerRef_builder{Id: js.id.Bytes()}.Build(),
			Join:        rec,
			DateUpdated: js.version,
		}
		if front {
			patch.Interfaces = changed(row.Interfaces, ifs)
			patch.Network = s.located(row.Network, said(ifs, row.Interfaces), "")
			patch.Hostname = z.Ptr(hj.GetHostname())
		}
		if _, err := s.own(ctx).CameraWorker().Patch(ctx, patch.Build()); err != nil {
			return nil, pollWrote(err, &answer)
		}
	case decIssued:
		answer.State = api.HostState_HOST_STATE_ADOPTED
		answer.Id = js.id.Bytes()
		answer.Alias = row.Alias
		answer.Certificate = js.join.GetCertificate()
	case decRejoin:
		// A public join cannot replace an approved key or broaden the adopted site.
		// A new key always requires a separate operator adoption, even when other
		// host kinds use an automatic readoption policy.
		rec, _ := s.ask(js, hj, from, true)
		answer.Id, answer.Alias, answer.Rejoin = js.id.Bytes(), row.Alias, true
		answer.Message = "known worker, new key: waiting for adoption"
		if _, err := s.own(ctx).CameraWorker().Patch(ctx, api.CameraWorkerPatchRequest_builder{
			Ref: api.CameraWorkerRef_builder{Id: js.id.Bytes()}.Build(), Join: rec, DateUpdated: js.version,
		}.Build()); err != nil {
			return nil, pollWrote(err, &answer)
		}
	}

	return api.CameraWorkerJoinResponse_builder{Answer: answer.Build()}.Build(), nil
}

func (s coreCameraWorker) RenewCertificate(ctx context.Context, req *api.CameraWorkerRenewCertificateRequest) (*api.CameraWorkerRenewCertificateResponse, error) {
	if err := cameraMessage(req); err != nil {
		return nil, err
	}
	key, err := csrKey(req.GetCsr())
	if err != nil {
		return nil, err
	}
	var out *api.CameraWorkerRenewCertificateResponse
	err = s.ownTx(ctx, func(ctx context.Context, own api.Server) error {
		// The frame retains the presented serial. A concurrent adoption/revoke must
		// not be overwritten by a renewal authorized against the previous identity.
		// The row is held before it is read: the worker's heartbeat writes it
		// outside any transaction, and would otherwise move the version this
		// patches with.
		if f, err := actor(ctx); err == nil && kindOf(f.Actor) == DomCameraWorker {
			if err := s.cameraLockWorker(ctx, f.Actor.Bytes()); err != nil {
				return err
			}
		}
		r, err := s.cameraWorkerActor(ctx)
		if err != nil {
			return err
		}
		if r.GetApprovedKeyFingerprint() == "" || key != r.GetApprovedKeyFingerprint() {
			return denied("worker renew", "a new key requires explicit operator adoption")
		}
		rec := r.GetJoin()
		if rec == nil {
			rec = &api.HostJoin{}
		} else {
			rec = proto.Clone(rec).(*api.HostJoin)
		}
		rec.SetCsr(req.GetCsr())
		rec.SetKeyFingerprint(key[:23])
		rec.SetRejoin(false)
		rec.SetHeldCertificate(nil)
		rec.SetOthers(nil)
		cert, serial, expiry, err := s.issueWorker(ctx, rec, mustId(r.GetId()))
		if err != nil {
			return err
		}
		rec.SetCertificate(cert)
		if _, err = own.CameraWorker().Patch(ctx, api.CameraWorkerPatchRequest_builder{Ref: api.CameraWorkerRef_builder{Id: r.GetId()}.Build(), Join: rec, Certificate: cert, CertSerial: z.Ptr(serial), DateCertIssued: timestamppb.New(s.d.now()), DateCertExpired: timestamppb.New(expiry), DateUpdated: r.GetDateUpdated()}.Build()); err != nil {
			return err
		}
		out = api.CameraWorkerRenewCertificateResponse_builder{Certificate: cert, CaBundle: s.bundle(ctx)}.Build()
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// resumeApprovedWorker is public certificate recovery, not new-key adoption.
// Valid certificates are returned unchanged; only expiry permits reissuance, so
// replaying a public CSR cannot revoke a still-working certificate's serial.
func (s coreCameraWorker) resumeApprovedWorker(ctx context.Context, id pdid.Id, hj *api.HostJoin, key, from string) (*api.CameraWorkerJoinResponse, error) {
	var out *api.CameraWorkerJoinResponse
	err := s.ownTx(ctx, func(ctx context.Context, own api.Server) error {
		// Held before it is read, as RenewCertificate holds it.
		if err := s.cameraLockWorker(ctx, id.Bytes()); err != nil {
			return err
		}
		w, err := own.CameraWorker().Get(ctx, api.CameraWorkerGetRequest_builder{Ref: api.CameraWorkerRef_builder{Id: id.Bytes()}.Build()}.Build())
		if err != nil {
			return err
		}
		if w.GetState() != api.HostState_HOST_STATE_ADOPTED || w.GetApprovedKeyFingerprint() != key || w.GetCertSerial() == "" {
			return denied("worker join", "worker approval changed")
		}
		cert := w.GetCertificate()
		if w.GetDateCertExpired() == nil || !w.GetDateCertExpired().AsTime().After(s.d.now()) {
			rec := s.joinRecord(hj, from, false)
			issued, serial, expiry, err := s.issueWorker(ctx, rec, id)
			if err != nil {
				return err
			}
			rec.SetCertificate(issued)
			if _, err = own.CameraWorker().Patch(ctx, api.CameraWorkerPatchRequest_builder{Ref: api.CameraWorkerRef_builder{Id: id.Bytes()}.Build(), Join: rec, Certificate: issued, CertSerial: z.Ptr(serial), DateCertIssued: timestamppb.New(s.d.now()), DateCertExpired: timestamppb.New(expiry), DateUpdated: w.GetDateUpdated()}.Build()); err != nil {
				return err
			}
			cert = issued
		}
		if len(cert) == 0 {
			return failed("approved worker has no stored certificate")
		}
		out = api.CameraWorkerJoinResponse_builder{Answer: api.JoinAnswer_builder{Id: w.GetId(), Alias: w.GetAlias(), State: api.HostState_HOST_STATE_ADOPTED, Certificate: cert, CaBundle: s.bundle(ctx)}.Build()}.Build()
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}
