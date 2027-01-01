package cmd

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/coreos/go-oidc/v3/oidc"
	"golang.org/x/oauth2"
	"google.golang.org/grpc/metadata"

	"github.com/lesomnus/payday/auth"
	"github.com/lesomnus/payday/auth/authoidc"
	"github.com/lesomnus/payday/frame"
)

// An access token from the issuer, for Shale's API (§33.8), which an app
// hands over once to start a delegation for the person it views for: a JWT
// the issuer signed, of the access-token type (`typ` `at+jwt`, RFC 9068),
// whose audience is Shale's API and which names the OAuth client it was
// issued to (`client_id`) and itself (`jti`). payday's `authoidc` takes
// nothing else by default; an ID token is none, whatever its audience says.
// The command line's is roster's `relying.Api` to read (cmd/terminal.go).
//
// Ory Hydra types every JWT it signs `JWT`, access tokens too, and no
// setting of it changes that. `auth.oidc.untyped_access_token` takes such a
// token as well (`Config.UntypedAccessToken`), held to everything else
// above and refused besides where its audience holds its own client or it
// carries what only an ID token does (`nonce`, `at_hash`). The audience is
// then what tells the two apart, so Shale's API must be no client's id at
// the issuer: [AuthConfig.checkUntyped] refuses the clients Shale knows of.

// checkUntyped refuses `auth.oidc.untyped_access_token` where the audience
// of the tokens delegations start with is the id of a client Shale knows:
// the console's, the command line's, or an app's that views on a person's
// behalf. That client's ID tokens would be addressed to Shale's API, and
// typed as an access token is, so nothing would tell them apart. The command
// line's audience is held to the same whatever this setting says
// ([AuthConfig.way]).
func (a AuthConfig) checkUntyped() error {
	aud := a.Delegation.Audience
	if !a.Oidc.UntypedAccessToken || aud == "" {
		return nil
	}
	if aud == a.Terminal.ClientId || slices.Contains(a.otherClients(), aud) {
		return fmt.Errorf("auth.oidc.untyped_access_token: %q is both Shale's API and a client at the issuer, whose ID tokens would then read as access tokens for the API; call the API something no client is called (auth.delegation.audience)", aud)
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
