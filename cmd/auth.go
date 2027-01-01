package cmd

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"

	"github.com/lesomnus/z"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/lesomnus/payday/auth"
	"github.com/lesomnus/payday/frame"
	"github.com/lesomnus/payday/pdid"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/identity"
	"github.com/lesomnus/shale/internal/pki"
	"github.com/lesomnus/shale/server/core"
)

// Resolver turns a claim into the frame a request is served in.
//
// Two kinds of principal exist (§33.1): people, who are Holders and arrive
// with a session, the command line's access token, a key of theirs for
// Shale, or, in development, a plain header; and hosts, whose certificate
// names their row. A host is served only while its row is adopted and records the serial of the certificate
// it presented, which is how an erased host or a replaced certificate is
// refused without a revocation list (§33.4).
//
// It reads through the server the wall was never installed on: working out
// who is calling happens before there is anybody to be walled by.
func Resolver(s *Server) auth.Resolver {
	return auth.ResolverFunc(func(ctx context.Context, id auth.Identity) (*frame.Frame, error) {
		f, err := resolve(ctx, s, id)
		if err == nil && f.Actor.Domain() == core.DomHolder {
			// Every road a person comes by passes here, a session whose row
			// is there already among them, which Provision does not see.
			s.seen(ctx, f.Tenant, f.Actor)
		}

		return f, err
	})
}

// resolve is the frame a claim names; see [Resolver].
func resolve(ctx context.Context, s *Server, id auth.Identity) (*frame.Frame, error) {
	own := s.Ungated
	if id.Id == "" {
		// A name: a person.
		if id.Tenant == "" || id.Alias == "" {
			return nil, fmt.Errorf("names nobody: %w", auth.ErrNoCredential)
		}
		ref := api.HolderRef_builder{
			Slug: api.HolderRefBySlug_builder{
				Alias:  z.Ptr(id.Alias),
				Tenant: api.TenantRef_builder{Alias: z.Ptr(id.Tenant)}.Build(),
			}.Build(),
		}.Build()
		f, err := holderFrame(ctx, own, ref)
		if err == nil || !errors.Is(err, auth.ErrNoCredential) || s.Identity == nil {
			return f, err
		}
		// Nobody here by that name: somebody roster knows arriving for
		// the first time gets their rows now (§33.1). The credential
		// itself was believed by whoever handed it over, which for a
		// name is the plain header of development mode.
		p, err := s.Identity.Lookup(ctx, id.Tenant, id.Alias)
		if err != nil {
			if errors.Is(err, identity.ErrNoPerson) || errors.Is(err, identity.ErrNoTenant) || errors.Is(err, identity.ErrRefused) {
				return nil, fmt.Errorf("%w: %s", auth.ErrNoCredential, err)
			}

			return nil, fmt.Errorf("%w: roster: %w", auth.ErrUnavailable, err)
		}
		if _, err := s.Provision(ctx, p); err != nil {
			return nil, err
		}

		return holderFrame(ctx, own, ref)
	}

	k, err := pdid.Parse(id.Id)
	if err != nil {
		return nil, fmt.Errorf("%w: %s", auth.ErrNoCredential, err)
	}

	switch k.Domain() {
	case core.DomHolder:
		if id.Authority == authorityRoster {
			return bearerFrame(ctx, s, k, id)
		}

		return holderFrame(ctx, own, api.HolderRef_builder{Id: k.Bytes()}.Build())
	case core.DomProducer, core.DomReader, core.DomNode, core.DomRelay, core.DomSatellite, core.DomCameraWorker:
		return hostFrame(ctx, own, k, id)
	default:
		return nil, fmt.Errorf("%w: a %s cannot call", auth.ErrNoCredential, k.Domain())
	}
}

func holderFrame(ctx context.Context, own api.Server, ref *api.HolderRef) (*frame.Frame, error) {
	v, err := own.Holder().Get(ctx, api.HolderGetRequest_builder{
		Ref: ref,
		Select: api.HolderSelect_builder{
			All:    z.Ptr(true),
			Tenant: api.TenantSelect_builder{All: z.Ptr(true)}.Build(),
		}.Build(),
	}.Build())
	if err != nil {
		return nil, refused(err)
	}

	actor, err := pdid.From(v.GetId())
	if err != nil {
		return nil, err
	}
	tenant, err := pdid.From(v.GetTenant().GetId())
	if err != nil {
		return nil, err
	}

	return frame.New(actor, tenant, frame.Grant{}).WithRow(v), nil
}

// bearerFrame is the person a key of theirs for Shale, or the command line's
// access token, names (§33.1), resolved to Shale's own row as a sign-in resolves them: somebody arriving for the
// first time gets their rows now, read from roster as Shale in the tenant
// roster answered the key in, since `Introspect` says who by identifier
// and not by name; somebody roster has suspended is refused as at a
// sign-in, and so is a key whose holder roster has no more.
//
// The frame is the person's, and the gate decides for them as for a
// session (`TenantPolicy.May`, `auth.operators`); payday's interceptor
// puts the key's grant on it -- its methods -- and refuses a method it
// does not name before anything here is asked.
//
// A key's scope -- the word Shale has roster keep on a key when it is
// minted, answered back by `Introspect` (`ApiKey.scope`, payday's
// `TokenIntrospectResponse.scope`) -- is not put here. payday's
// interceptor puts it on the frame each call is served with, beside the
// grant and over whatever this answered; the scope beside `pd.Wall` and
// `pd.Grouped` reads it there (`core.Reaches`: a list of cameras the key
// is narrowed to), and so does the gate, which refuses such a key every
// method a list does not confine. It is the key's, not the person's:
// nothing that is kept per person (`Sites.Of`, `identity.Operators`, the
// standing of sessions) may hold it, what [keys] keeps is per key, and
// the list is remembered by its own identifier.
func bearerFrame(ctx context.Context, s *Server, k pdid.Id, id auth.Identity) (*frame.Frame, error) {
	own := s.Ungated
	ref := api.HolderRef_builder{Id: k.Bytes()}.Build()
	f, err := holderFrame(ctx, own, ref)
	if err == nil || !errors.Is(err, auth.ErrNoCredential) || s.Identity == nil {
		return f, err
	}
	tenant, err := pdid.Parse(id.TenantId)
	if err != nil {
		return nil, fmt.Errorf("%w: roster named no tenant for the bearer: %s", auth.ErrNoCredential, err)
	}
	p, err := s.Identity.PersonIn(ctx, tenant, k)
	if err != nil {
		if errors.Is(err, identity.ErrNoPerson) || errors.Is(err, identity.ErrNoTenant) || errors.Is(err, identity.ErrRefused) {
			return nil, fmt.Errorf("%w: %s", auth.ErrNoCredential, err)
		}

		return nil, fmt.Errorf("%w: roster: %w", auth.ErrUnavailable, err)
	}
	if _, err := s.Provision(ctx, p); err != nil {
		return nil, err
	}

	return holderFrame(ctx, own, ref)
}

// hostFrame resolves a host by its row, and refuses it unless adopted and,
// over mTLS, presenting the certificate the row records.
func hostFrame(ctx context.Context, own api.Server, k pdid.Id, id auth.Identity) (*frame.Frame, error) {
	var (
		state  api.HostState
		serial string
		tenant pdid.Id
		row    proto.Message
	)

	switch k.Domain() {
	case core.DomProducer:
		v, err := own.Producer().Get(ctx, api.ProducerGetRequest_builder{Ref: api.ProducerRef_builder{Id: k.Bytes()}.Build()}.Build())
		if err != nil {
			return nil, refused(err)
		}
		state, serial, row = v.GetState(), v.GetCertSerial(), v
		tenant, _ = pdid.From(v.GetTenant().GetId())
	case core.DomCameraWorker:
		v, err := own.CameraWorker().Get(ctx, api.CameraWorkerGetRequest_builder{Ref: api.CameraWorkerRef_builder{Id: k.Bytes()}.Build()}.Build())
		if err != nil {
			return nil, refused(err)
		}
		state, serial, row = v.GetState(), v.GetCertSerial(), v
		tenant, _ = pdid.From(v.GetTenant().GetId())
	case core.DomReader:
		v, err := own.Reader().Get(ctx, api.ReaderGetRequest_builder{Ref: api.ReaderRef_builder{Id: k.Bytes()}.Build()}.Build())
		if err != nil {
			return nil, refused(err)
		}
		state, serial, row = v.GetState(), v.GetCertSerial(), v
		tenant, _ = pdid.From(v.GetTenant().GetId())
	case core.DomNode:
		v, err := own.Node().Get(ctx, api.NodeGetRequest_builder{Ref: api.NodeRef_builder{Id: k.Bytes()}.Build()}.Build())
		if err != nil {
			return nil, refused(err)
		}
		state, serial, row = v.GetState(), v.GetCertSerial(), v
	case core.DomRelay:
		v, err := own.Relay().Get(ctx, api.RelayGetRequest_builder{Ref: api.RelayRef_builder{Id: k.Bytes()}.Build()}.Build())
		if err != nil {
			return nil, refused(err)
		}
		state, serial, row = v.GetState(), v.GetCertSerial(), v
	case core.DomSatellite:
		v, err := own.Satellite().Get(ctx, api.SatelliteGetRequest_builder{Ref: api.SatelliteRef_builder{Id: k.Bytes()}.Build()}.Build())
		if err != nil {
			return nil, refused(err)
		}
		state, serial, row = v.GetState(), v.GetCertSerial(), v
	}

	if state != api.HostState_HOST_STATE_ADOPTED {
		return nil, fmt.Errorf("%w: host %s is not adopted", auth.ErrNoCredential, k)
	}

	// The serial of the certificate this connection was made with must be
	// the one the row records; a plain header (development) has none.
	if id.Method == auth.MethodMTls {
		cert, ok := peerCert(ctx)
		if !ok {
			return nil, fmt.Errorf("%w: no client certificate", auth.ErrNoCredential)
		}
		if pki.Serial(cert) != serial {
			return nil, fmt.Errorf("%w: the certificate of host %s was replaced", auth.ErrNoCredential, k)
		}
	}

	return frame.New(k, tenant, frame.Grant{}).WithRow(row), nil
}

// refused says why the row of a caller could not be read. A row that is not
// there is a credential that names nobody. An answer the server gave in its
// own words stands. Anything else is the database not answering -- during a
// network outage the CP could not reach PostgreSQL for a quarter of an hour
// (2026-10-13) and every host was told Internal, which reads as a bug and not
// as "try again" -- so it is Unavailable.
func refused(err error) error {
	if status.Code(err) == codes.NotFound {
		return fmt.Errorf("%w: %s", auth.ErrNoCredential, err)
	}
	if _, ok := status.FromError(err); ok {
		return err
	}

	return fmt.Errorf("%w: %w", auth.ErrUnavailable, err)
}

func peerCert(ctx context.Context) (*x509.Certificate, bool) {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return nil, false
	}
	info, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(info.State.VerifiedChains) == 0 || len(info.State.VerifiedChains[0]) == 0 {
		return nil, false
	}

	return info.State.VerifiedChains[0][0], true
}
