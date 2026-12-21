package core

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/identity"
)

// People are roster's rows first (§33.1): `holder add` makes the person
// there and then here, anchored on the same identifier, and a password is
// roster's to issue. Nothing here holds a secret.
type coreHolder struct {
	Core
	api.HolderServiceServer
}

func (s Core) Holder() api.HolderServiceServer {
	return coreHolder{s, s.Next().Holder()}
}

// Add makes the person at roster, in the caller's tenant, and then the row
// here. A row with an identifier of its own is refused: the identifier is
// roster's.
func (s coreHolder) Add(ctx context.Context, req *api.HolderAddRequest) (*api.Holder, error) {
	if s.d.Identity == nil {
		return nil, status.Error(codes.FailedPrecondition, "no identity store: this deployment has no roster to make a person at")
	}
	if len(req.GetId()) > 0 {
		return nil, invalid("id", "a person's identifier is roster's to mint")
	}
	if req.GetAlias() == "" {
		return nil, invalid("alias", "a person has an alias")
	}
	f, err := actor(ctx)
	if err != nil {
		return nil, err
	}
	t, err := s.own(ctx).Tenant().Get(ctx, api.TenantGetRequest_builder{Ref: api.TenantRef_builder{Id: f.Tenant.Bytes()}.Build()}.Build())
	if err != nil {
		return nil, err
	}
	if ref := req.GetTenant(); ref != nil {
		if id := ref.GetId(); len(id) > 0 && string(id) != string(t.GetId()) {
			return nil, invalid("tenant", "a person is made in the caller's own tenant")
		}
		if a := ref.GetAlias(); a != "" && a != t.GetAlias() {
			return nil, invalid("tenant", "a person is made in the caller's own tenant")
		}
	}
	p, err := s.d.Identity.AddPerson(ctx, t.GetAlias(), req.GetAlias(), req.GetName())
	if err != nil {
		return nil, rosterErr(err)
	}
	r := api.HolderAddRequest_builder{
		Id:       p.Id.Bytes(),
		Tenant:   api.TenantRef_builder{Id: t.GetId()}.Build(),
		Alias:    p.Alias,
		Name:     req.GetName(),
		Desc:     req.GetDesc(),
		Labels:   req.GetLabels(),
		AllSites: req.GetAllSites(),
	}

	return s.HolderServiceServer.Add(ctx, r.Build())
}

// rosterErr is what roster's refusal means to a caller here.
func rosterErr(err error) error {
	switch {
	case errors.Is(err, identity.ErrNoTenant), errors.Is(err, identity.ErrNoPerson):
		return status.Error(codes.NotFound, err.Error())
	}
	if st, ok := status.FromError(err); ok && st.Code() != codes.OK {
		return status.Error(st.Code(), "roster: "+st.Message())
	}

	return status.Errorf(codes.Unavailable, "roster: %s", err.Error())
}
