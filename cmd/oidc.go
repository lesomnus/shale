package cmd

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/coreos/go-oidc/v3/oidc"
	"golang.org/x/oauth2"
	"google.golang.org/grpc/metadata"

	"github.com/lesomnus/payday/auth"
	"github.com/lesomnus/payday/auth/authoidc"
	"github.com/lesomnus/payday/auth/authsession"
	"github.com/lesomnus/payday/frame"
	"github.com/lesomnus/payday/pdid"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/identity"
	"github.com/lesomnus/shale/server/core"
)

// An access token from the issuer, for Shale's API (§33.1, §33.8): a JWT the
// issuer signed, of the access-token type (`typ` `at+jwt`, RFC 9068), whose
// audience is Shale's API and which names the OAuth client it was issued
// to (`client_id`) and itself (`jti`). payday's `authoidc` takes nothing
// else by default; an ID token is none, whatever its audience says.
// Two take one: the CLI, on every call it makes, and an app starting a
// delegation, once for the person it views for.
//
// Ory Hydra types every JWT it signs `JWT`, access tokens too, and no
// setting of it changes that. `auth.oidc.untyped_access_token` takes such a
// token as well (`Config.UntypedAccessToken`), held to everything else
// above and refused besides where its audience holds its own client or it
// carries what only an ID token does (`nonce`, `at_hash`). The audience is
// then what tells the two apart, so Shale's API must be no client's id at
// the issuer: [AuthConfig.checkUntyped] refuses the clients Shale knows of.

// apiAudience is what the issuer calls Shale's API: `auth.oidc.audience`,
// or `auth.delegation.audience`.
func (a AuthConfig) apiAudience() string {
	if a.Oidc.Audience != "" {
		return a.Oidc.Audience
	}

	return a.Delegation.Audience
}

// checkUntyped refuses `auth.oidc.untyped_access_token` where an audience
// Shale reads access tokens for is the id of a client Shale knows: the
// console's, the CLI's, or an app's that views on a person's behalf. That
// client's ID tokens would be addressed to Shale's API, and typed as an
// access token is, so nothing would tell them apart.
func (a AuthConfig) checkUntyped() error {
	if !a.Oidc.UntypedAccessToken {
		return nil
	}
	clients := []string{a.Oidc.ClientId, a.Oidc.Cli()}
	for client := range a.Delegation.Clients {
		clients = append(clients, client)
	}
	for _, aud := range []string{a.apiAudience(), a.Delegation.Audience} {
		if aud == "" {
			continue
		}
		for _, client := range clients {
			if client == aud {
				return fmt.Errorf("auth.oidc.untyped_access_token: %q is both Shale's API and a client at the issuer, whose ID tokens would then read as access tokens for the API; call the API something no client is called (auth.oidc.audience, auth.delegation.audience)", aud)
			}
		}
	}

	return nil
}

// accessOut is what a verified access token says beyond its subject, handed
// back out of the claims callback through the context it is called with.
type accessOut struct{ claims authoidc.AccessClaims }

type accessOutKey struct{}

// newAccess reads access tokens for `audience` from the bearer header:
// payday's verifier, which asks the issuer for its keys when the first
// token comes, so a control plane whose issuer is down still starts.
func newAccess(ctx context.Context, issuer, audience string, untyped bool, client *http.Client) (auth.Handler, error) {
	if client != nil {
		ctx = context.WithValue(ctx, oauth2.HTTPClient, client)
	}

	return authoidc.New(ctx, authoidc.Config{
		Issuer:             issuer,
		Audience:           audience,
		UntypedAccessToken: untyped,
		Lazy:               true,
		Claims: func(ctx context.Context, t *oidc.IDToken) (auth.Identity, error) {
			c, err := authoidc.ReadAccess(t, audience)
			if err != nil {
				return auth.Identity{}, err
			}
			if out, ok := ctx.Value(accessOutKey{}).(*accessOut); ok {
				out.claims = c
			}

			return auth.Identity{Id: c.Subject, Grant: frame.Whole(), DateExpired: c.DateExpired}, nil
		},
	})
}

// bearerJwt is the bearer token a call carries when it has the shape of a
// JWT, and "" otherwise: a person's key (`rt_`), a delegation (`rd_`) and
// the rest are another handler's.
func bearerJwt(ctx context.Context) string {
	md, _ := metadata.FromIncomingContext(ctx)
	for _, v := range md.Get(auth.Header) {
		raw, ok := strings.CutPrefix(v, auth.BearerScheme+" ")
		if ok && strings.Count(strings.TrimSpace(raw), ".") == 2 {
			return strings.TrimSpace(raw)
		}
	}

	return ""
}

// errNotTerminal is an access token issued to a client that is not the
// CLI's: an app's, say, which is to view on a person's behalf through a
// delegation and not call as them.
var errNotTerminal error = auth.Refusal("an access token issued to another client than the CLI's")

// errOperatorsOnly is what the CLI is told of somebody who signed in at the
// issuer and is no operator.
var errOperatorsOnly error = auth.Refusal("the CLI signs in operators only")

// terminalHandler reads the access token the CLI presents on every call
// (`authoidc.Terminal`), on either surface. It is the CLI's alone: the
// token was issued to `auth.oidc.cli_client_id`, so a token issued to an
// app for its delegations is not taken as the person. The person is `sub`,
// whose rows are made on first arrival as at a sign-in, held to their
// standing at roster as a session is -- from when they signed in at the
// issuer, which a later renewal does not move -- and the CLI signs in
// operators only.
func (s *Server) terminalHandler(h auth.Handler, client string) auth.Handler {
	return auth.HandlerFunc(func(ctx context.Context) (auth.Identity, error) {
		if bearerJwt(ctx) == "" {
			return auth.Identity{}, auth.ErrNoCredential
		}
		out := &accessOut{}
		id, err := h.Handle(context.WithValue(ctx, accessOutKey{}, out))
		if err != nil {
			return auth.Identity{}, err
		}
		if out.claims.ClientId != client {
			return auth.Identity{}, fmt.Errorf("%s: %w", authoidc.Method, errNotTerminal)
		}
		holder, err := pdid.Parse(id.Id)
		if err != nil || holder.Domain() != core.DomHolder {
			return auth.Identity{}, fmt.Errorf("%s: the token names nobody here", authoidc.Method)
		}
		tenant, err := s.terminalTenant(ctx, holder)
		if err != nil {
			return auth.Identity{}, err
		}
		began := out.claims.DateAuthenticated
		if began.IsZero() {
			began = out.claims.DateIssued
		}
		v := authsession.Session{Id: holder.String(), TenantId: tenant.String(), Held: map[string]string{heldIssued: strconv.FormatInt(began.UnixNano(), 10)}}
		if err := s.standing.check(ctx, v); err != nil {
			return auth.Identity{}, err
		}
		if err := s.mayOperate(ctx, SurfaceCluster, tenant, holder); err != nil {
			if errors.Is(err, auth.ErrUnavailable) {
				return auth.Identity{}, err
			}

			return auth.Identity{}, fmt.Errorf("%s: %w: %w", authoidc.Method, errOperatorsOnly, err)
		}

		return auth.Identity{
			Id: holder.String(), TenantId: tenant.String(), Grant: frame.Whole(),
			Method: id.Method, DateAuthenticated: id.DateAuthenticated, DateExpired: id.DateExpired,
		}, nil
	})
}

// terminalTenant is the tenant of the person a token names: their row
// here, or, arriving for the first time, roster's answer, from which their
// rows are made.
func (s *Server) terminalTenant(ctx context.Context, holder pdid.Id) (pdid.Id, error) {
	f, err := holderFrame(ctx, s.Ungated, api.HolderRef_builder{Id: holder.Bytes()}.Build())
	if err == nil {
		return f.Tenant, nil
	}
	if !errors.Is(err, auth.ErrNoCredential) {
		return pdid.Nil, err
	}
	p, err := s.ssoPerson(ctx, holder.String())
	if err != nil {
		if errors.Is(err, identity.ErrNoPerson) || errors.Is(err, identity.ErrRefused) {
			// Refused, and not passed on: a token that names nobody here
			// is no credential for the handlers after this one either.
			return pdid.Nil, fmt.Errorf("%s: %w", authoidc.Method, err)
		}

		return pdid.Nil, fmt.Errorf("%w: roster: %w", auth.ErrUnavailable, err)
	}
	if _, err := s.Provision(ctx, p); err != nil {
		return pdid.Nil, err
	}

	return p.Tenant, nil
}

// readAccess is an access token handed over in a request's body rather than
// presented as the call's credential -- an app's person, at the start of a
// delegation -- read as the handler reads one: the person, and the client
// it was issued to.
func readAccess(ctx context.Context, h auth.Handler, token string) (sub, client string, err error) {
	token = strings.TrimSpace(token)
	if token == "" {
		return "", "", errors.New("no access token")
	}
	out := &accessOut{}
	ctx = metadata.NewIncomingContext(ctx, metadata.Pairs(auth.Header, auth.BearerScheme+" "+token))
	id, err := h.Handle(context.WithValue(ctx, accessOutKey{}, out))
	if err != nil {
		return "", "", err
	}
	if id.Id == "" || out.claims.ClientId == "" {
		return "", "", errors.New("the access token names no person or no client")
	}

	return id.Id, out.claims.ClientId, nil
}
