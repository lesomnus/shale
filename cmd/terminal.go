package cmd

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/lesomnus/payday/auth"
	"github.com/lesomnus/payday/pdid"
	"github.com/lesomnus/roster/terminal"

	"github.com/lesomnus/shale/internal/identity"
	"github.com/lesomnus/shale/server/core"
)

// TerminalConfig is `auth.terminal`: where a person signs in from a command
// line (`shale auth login`, §33.1), which the control plane names and roster
// carries out. Both HTTP listeners answer it to anybody at
// [terminal.WayPath], so nothing in it is a secret.
//
// Two roads, and a deployment may have either or both: the issuer
// (`auth.oidc.issuer`), for which it says ClientId and Audience, and
// roster's account app, for which it says Account. With neither, nobody
// signs in from a command line.
type TerminalConfig struct {
	// ClientId is the command line's client at the issuer: a public one,
	// since a program on somebody's machine keeps no secret, and not the
	// console's (`auth.oidc.client_id`) nor an app's.
	ClientId string `yaml:"client_id"`
	// Audience is what the issuer calls Shale's API: the `aud` of the
	// access tokens the command line presents. It is the id of no client
	// there, since an ID token's audience is the client it was issued to,
	// and Hydra types both tokens alike.
	Audience string `yaml:"audience"`
	// Scopes are what the command line asks the issuer for; empty is
	// `openid offline_access`. What somebody may call is what roster grants
	// them, and no scope.
	Scopes []string `yaml:"scopes"`
	// Account is the address of roster's account app as a person's browser
	// reaches it, with `account.terminal` on there: a sign-in ends with a
	// key of roster's for Shale. It is the road where there is no issuer,
	// and the one for a sign-in narrowed to some methods (`--allow`). It is
	// not `auth.roster.account`, which is where this server reaches the
	// same app for the console's Tokens page.
	Account string `yaml:"account"`
}

// way is where a person signs in from a command line here, refused where it
// could not work or would take a token it should not.
func (a AuthConfig) way() (terminal.Way, error) {
	t, w := a.Terminal, terminal.Way{}
	// An issuer alone is the browser's.
	if t.ClientId != "" || t.Audience != "" || len(t.Scopes) != 0 {
		w.Issuer, w.ClientId, w.Audience, w.Scopes = a.Oidc.Issuer, t.ClientId, t.Audience, t.Scopes
	}
	if t.Account != "" {
		w.Account, w.App = t.Account, identity.Agent
	}
	if a.Roster.None && (w.ClientId != "" || w.Account != "") {
		return terminal.Way{}, errors.New("auth.terminal: who signs in is roster's to say, and there is no identity store")
	}
	if err := w.Check(a.otherClients()...); err != nil {
		return terminal.Way{}, fmt.Errorf("auth.%w", err)
	}

	return w, nil
}

// otherClients are the clients at the issuer that Shale knows of and that
// are not the command line's: the console's, and the apps' that view on
// their people's behalf.
func (a AuthConfig) otherClients() []string {
	var vs []string
	if a.Oidc.ClientId != "" {
		vs = append(vs, a.Oidc.ClientId)
	}
	for client := range a.Delegation.Clients {
		vs = append(vs, client)
	}

	return vs
}

// rosterAskedFor is how long a start waits for what it only says.
const rosterAskedFor = 10 * time.Second

// checkPasswords says, as the control plane starts, which tenants sign their
// people in with a password at roster where this deployment takes none
// (`auth.sso_only`) and sends command lines to roster's account app: that
// page is roster's, and asks for what the tenant lets it. It is said and not
// refused, since a tenant's administrator changes it at roster while Shale
// runs, and recording does not wait on that.
func (s *Server) checkPasswords(ctx context.Context) {
	if !s.cfg.Auth.SsoOnly || s.terminal.Account == "" {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, rosterAskedFor)
	defer cancel()
	tenants, err := s.Identity.Tenants(ctx)
	for _, t := range tenants {
		takes, terr := s.Identity.TakesPassword(ctx, t)
		if terr != nil {
			err = errors.Join(err, terr)
			continue
		}
		if takes {
			s.Deps.Log.WarnContext(ctx, "auth.sso_only takes no password here, and roster's account app (auth.terminal.account) signs this tenant's people in with one: turn it off for the tenant at roster (config.password: false), or leave auth.terminal.account out", "tenant", t)
		}
	}
	if err != nil {
		s.Deps.Log.WarnContext(ctx, "auth.sso_only: roster could not be asked whether its account app (auth.terminal.account) takes a password", "err", err.Error())
	}
}

// tokenHandler reads the access token a command line presents on every call,
// as roster's `relying.Api` reads one ([identity.Bearers.Token]): issued by
// the issuer for Shale's API, to the command line's client and no other, to
// somebody in good standing who has not signed out everywhere since. A
// stream opened with one is cut when roster says its person stopped being
// that, and otherwise at the token's end.
func (s *Server) tokenHandler() auth.Handler {
	return auth.HandlerFunc(func(ctx context.Context) (auth.Identity, error) {
		token := bearerJwt(ctx)
		if token == "" {
			return auth.Identity{}, auth.ErrNoCredential
		}
		id, err := s.bearers.Token(ctx, token)
		if err != nil {
			return auth.Identity{}, err
		}
		holder, err := pdid.Parse(id.Id)
		if err != nil || holder.Domain() != core.DomHolder {
			return auth.Identity{}, fmt.Errorf("the token names nobody here: %w", auth.ErrUnknownToken)
		}
		id.Authority, id.Changed = authorityRoster, s.keys.stop(holder)

		return id, nil
	})
}

// errNarrowed is a key that is not its whole person, on the cluster API.
var errNarrowed error = auth.Refusal("the cluster API takes a whole sign-in and no key narrowed to some methods, which is for the tenant API")

// whole takes of a handler's callers those who came as all of themselves: a
// sign-in at a terminal that was not narrowed. The cluster API serves
// operators, whom the gate asks for all of Shale on every call, and a key
// made for a script stays on the tenant API whoever's it is.
func whole(h auth.Handler) auth.Handler {
	return auth.HandlerFunc(func(ctx context.Context) (auth.Identity, error) {
		id, err := h.Handle(ctx)
		if err == nil && (!id.Grant.AnyAction() || id.Scope != "") {
			return auth.Identity{}, errNarrowed
		}

		return id, err
	})
}
