package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"github.com/lesomnus/z"

	"github.com/lesomnus/payday/auth"
	"github.com/lesomnus/payday/auth/authoidc"
	"github.com/lesomnus/payday/auth/authsession"
	"github.com/lesomnus/payday/frame"
	"github.com/lesomnus/payday/pdid"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/identity"
	"github.com/lesomnus/shale/internal/sso"
)

// Single sign-on (§33.1): each HTTP listener is a relying party of the
// issuer `auth.oidc` names, through payday's `authoidc.Page`, and what a
// sign-in ends in is the same session cookie a password mints -- sealed
// under the KEK, one per surface, read by the same handler. The routes, on
// both listeners:
//
//	GET  /oidc/login?next=      a flow begins: state, nonce, PKCE; to the issuer
//	GET  /oidc/callback         the code exchanged, the ID token verified, a session
//	POST /oidc/logout           this session ended, then the issuer's (two hops)
//	GET  /session               who this browser is signed in as here
//	GET  /session/ways          how one signs in here: password, SSO, the issuer
//	GET  /session/return?to=    on to a page of this deployment's, after a sign-in
//
// The cluster listener signs in operators only; the tenant listener signs
// in anybody of a tenant this deployment serves. The CLI signs in through
// the issuer on its own (`authoidc.Terminal`) and presents an access token
// for Shale's API on every call (cmd/oidc.go).

// pathReturn is where a sign-in through one listener sends the browser on
// to a page of this deployment's on another origin: the console, which is
// served by the tenant listener, signs in to the cluster listener too.
const pathReturn = "/session/return"

func surfaceName(surface Surface) string {
	if surface == SurfaceCluster {
		return "cluster"
	}

	return "tenant"
}

// passwordOn says whether a password signs anybody in here.
func (s *Server) passwordOn() bool { return !s.cfg.Auth.SsoOnly }

// origin is where a browser reaches a surface's listener: configured, or in
// development the listener's own address.
func (s *Server) origin(surface Surface) string {
	v := s.cfg.Auth.Oidc.TenantOrigin
	if surface == SurfaceCluster {
		v = s.cfg.Auth.Oidc.ClusterOrigin
	}
	if v != "" {
		return sso.Origin(v)
	}
	if a := s.HttpAddr(surface); a != "" && s.cfg.IsDev() {
		return sso.DevOrigin(a)
	}

	return ""
}

// pageOrigins are the origins this deployment names for its pages, besides
// a listener's own: where the console is served and the origins the
// listeners take calls from with credentials (`http.origins`).
func (s *Server) pageOrigins() []string {
	vs := []string{s.origin(SurfaceTenant), s.origin(SurfaceCluster)}
	for _, x := range append(slices.Clone(s.cfg.Server.Http.Origins), s.cfg.Cluster.Http.Origins...) {
		vs = append(vs, sso.Origin(x))
	}

	return slices.DeleteFunc(vs, func(v string) bool { return v == "" })
}

// next is where a browser may be sent on after a sign-in: a URL on an origin
// this deployment answers at or names for its pages, or a path on `own`;
// anything else is `own`'s root, so a sign-in is not an open redirect.
func (s *Server) next(own, v string) string {
	if v == "" {
		return own + "/"
	}
	u, err := url.Parse(v)
	if err != nil {
		return own + "/"
	}
	if u.Scheme == "" && u.Host == "" && strings.HasPrefix(u.Path, "/") && !strings.HasPrefix(u.Path, "//") && !strings.Contains(u.Path, "\\") {
		return own + u.RequestURI() + fragment(u)
	}
	if o := sso.Origin(v); o != "" && (o == own || slices.Contains(s.pageOrigins(), o)) {
		return u.String()
	}

	return own + "/"
}

func fragment(u *url.URL) string {
	if u.Fragment == "" {
		return ""
	}

	return "#" + u.EscapedFragment()
}

// console is where the console is served, for a browser that lands on the
// cluster listener: the tenant listener's origin, or this one's root when
// it is not known.
func (s *Server) console(own string) string {
	if o := s.origin(SurfaceTenant); o != "" {
		return o + "/"
	}

	return own + "/"
}

// mountSso puts the routes on one listener's mux. `page` is nil where
// there is no issuer.
func (s *Server) mountSso(surface Surface, page *authoidc.Page, own string, h interface {
	Handle(string, http.Handler)
}) {
	h.Handle("GET /session", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { s.who(surface, w, r) }))
	h.Handle("GET /session/ways", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { s.ways(w, r) }))
	if page == nil {
		return
	}
	h.Handle("GET "+pathReturn, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		to := r.URL.Query().Get("to")
		dest := s.next(own, to)
		if to == "" && surface == SurfaceCluster {
			dest = s.console(own)
		}
		http.Redirect(w, r, dest, http.StatusSeeOther)
	}))
	if surface == SurfaceCluster {
		// A sign-out lands at the listener's root, which on the cluster
		// listener is no page: on to the console.
		h.Handle("GET /{$}", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, s.console(own), http.StatusSeeOther)
		}))
	}
	page.Mount(logoutFrom{h: h, own: own, others: s.pageOrigins})
}

// logoutFrom mounts a page's routes, holding its sign-out to the origins
// this deployment serves its pages from. `authoidc.Page` takes a sign-out
// from its listener's own origin alone; the console signs out of the
// cluster listener from the tenant listener's origin, so a sign-out from
// an origin this deployment names for its pages is taken as the
// listener's own. One from any other origin is refused as it was.
type logoutFrom struct {
	h interface {
		Handle(string, http.Handler)
	}
	own    string
	others func() []string
}

func (m logoutFrom) Handle(pattern string, next http.Handler) {
	if pattern != "POST "+sso.Path+"/logout" {
		m.h.Handle(pattern, next)
		return
	}
	m.h.Handle(pattern, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if o := r.Header.Get("Origin"); o != "" && o != m.own && slices.Contains(m.others(), o) {
			r = r.Clone(r.Context())
			r.Header.Set("Origin", m.own)
		}
		next.ServeHTTP(w, r)
	}))
}

// newPage is one listener's sign-in through the issuer.
func (s *Server) newPage(surface Surface, own string) (*authoidc.Page, error) {
	c, err := s.cfg.Auth.Oidc.Page(own, "/")
	if err != nil {
		return nil, err
	}
	opts := []authoidc.PageOption{
		authoidc.WithPageSession(s.pageSession(surface)),
		authoidc.WithRefused(s.pageRefused(surface, own)),
		authoidc.WithPageLogger(slog.Default().With("surface", surfaceName(surface))),
	}
	if s.oidcClient != nil {
		opts = append(opts, authoidc.WithPageClient(s.oidcClient))
	}

	return authoidc.NewPage(c, s.Sessions[surface], opts...)
}

// Why a sign-in through the issuer ends in no session, for the page a
// person is shown; the cause is the log's.
var (
	errNoDirectory   = errors.New("the directory cannot be asked")
	errNotOperator   = errors.New("not an operator")
	errNoProvisioned = errors.New("the person's rows were not made")
)

// pageSession is who a sign-in is here (§33.1): the `sub` roster vouches
// for, in a tenant this deployment serves, an operator on the cluster
// listener, with their rows made or refreshed.
func (s *Server) pageSession(surface Surface) authoidc.PageSession {
	return func(ctx context.Context, si authoidc.PageSignedIn) (authsession.Session, error) {
		p, err := s.ssoPerson(ctx, si.IdToken.Subject)
		if err != nil {
			if errors.Is(err, identity.ErrNoPerson) || errors.Is(err, identity.ErrRefused) {
				return authsession.Session{}, err
			}

			return authsession.Session{}, fmt.Errorf("%w: %w", errNoDirectory, err)
		}
		if surface == SurfaceCluster {
			if err := s.mayOperate(ctx, surface, p.Tenant, p.Id); err != nil {
				return authsession.Session{}, fmt.Errorf("%w: %w", errNotOperator, err)
			}
		}
		if _, err := s.Provision(ctx, p); err != nil {
			if _, ok := errors.AsType[elsewhereError](err); ok {
				return authsession.Session{}, err
			}

			return authsession.Session{}, fmt.Errorf("%w: %w", errNoProvisioned, err)
		}
		s.Deps.Log.InfoContext(ctx, "sso: signed in", "surface", surfaceName(surface), "tenant", p.TenantAlias, "alias", p.Alias)

		return issued(authsession.Session{Id: p.Id.String(), TenantId: p.Tenant.String(), Grant: frame.Whole()}), nil
	}
}

// pageRefused is what a person is shown when a sign-in did not end in the
// console: one sentence and a way back. Which check failed is the log's.
func (s *Server) pageRefused(surface Surface, own string) func(http.ResponseWriter, *http.Request, error) {
	return func(w http.ResponseWriter, r *http.Request, err error) {
		back := s.console(own)
		if surface == SurfaceTenant {
			back = own + "/"
		}
		if !errors.Is(err, authoidc.ErrSignInRefused) && !errors.Is(err, authoidc.ErrIssuerUnavailable) {
			s.Deps.Log.WarnContext(r.Context(), "sso: sign-in refused", "surface", surfaceName(surface), "err", err.Error())
		}
		w.Header().Set("Cache-Control", "no-store")
		switch {
		case errors.Is(err, authoidc.ErrIssuerUnavailable):
			page(w, http.StatusBadGateway, "The sign-in service is not answering", "Try again in a moment.", back)
		case errors.Is(err, authoidc.ErrSignInRefused):
			page(w, http.StatusBadRequest, "The sign-in did not complete", "Start again from the console.", back)
		case errors.Is(err, identity.ErrNoPerson), errors.Is(err, identity.ErrRefused):
			page(w, http.StatusForbidden, "Not somebody this deployment serves", "Your account is not in a tenant this deployment serves.", back)
		case errors.Is(err, errNotOperator):
			page(w, http.StatusForbidden, "Operators only", "The cluster API serves the people roster grants all of Shale to.", back)
		case errors.Is(err, errNoDirectory):
			page(w, http.StatusBadGateway, "The directory is not answering", "Try again in a moment.", back)
		default:
			if v, ok := errors.AsType[elsewhereError](err); ok {
				page(w, http.StatusConflict, "You are known here by another identifier", v.Message()+".", back)
				return
			}
			page(w, http.StatusInternalServerError, "The sign-in did not complete", "Try again in a moment.", back)
		}
	}
}

// Ways is how one signs in here, which the console and the CLI read before
// drawing a form or starting a sign-in. Nothing in it is a secret.
type Ways struct {
	Password bool   `json:"password"`
	Sso      bool   `json:"sso"`
	Issuer   string `json:"issuer,omitempty"`
	Login    string `json:"login,omitempty"`
	// CliClientId is the CLI's client at the issuer, and Audience what the
	// access tokens it presents are for; an empty CliClientId is no single
	// sign-on from the CLI.
	CliClientId string `json:"cli_client_id,omitempty"`
	Audience    string `json:"audience,omitempty"`
	// Cluster is where the cluster API's HTTP listener answers browsers, when
	// that is not this listener's host one port up -- an Ingress in front
	// (§40.4). The console asks for it before it opens the operators' half.
	Cluster string `json:"cluster,omitempty"`
}

func (s *Server) ways(w http.ResponseWriter, _ *http.Request) {
	v := Ways{Password: s.passwordOn() && s.Identity != nil}
	if s.cfg.Auth.Oidc.On() && s.Kek != nil {
		v.Sso, v.Issuer, v.Login = true, s.cfg.Auth.Oidc.Issuer, sso.PathLogin
		if s.terminal != nil {
			v.CliClientId, v.Audience = s.cfg.Auth.Oidc.Cli(), s.cfg.Auth.apiAudience()
		}
	}
	v.Cluster = s.cfg.Auth.Oidc.ClusterOrigin
	writeJson(w, http.StatusOK, v)
}

// Who is the answer to `GET /session`.
type Who struct {
	Id     string `json:"id"`
	Tenant string `json:"tenant"`
	Alias  string `json:"alias"`
	Name   string `json:"name,omitempty"`
	// Who is `@tenant/alias`, as people read it.
	Who string `json:"who"`
	// Identity names what the session lets its caller see
	// (`authsession.IdentityOf`), which is what the console names its store
	// by: every call the store makes says it (`payday-identity`), and the
	// session handler serves the call only as a session it names, so a
	// page left holding one person's store under the next person's cookie
	// is refused rather than reading their rows into it.
	Identity string `json:"identity"`
	// Sso says the session came from the issuer, so signing out of it is two
	// hops.
	Sso bool `json:"sso"`
	// Operator says whether this person may change anything on this surface.
	Operator bool `json:"operator"`
}

func (s *Server) who(surface Surface, w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	sessions := s.Sessions[surface]
	if sessions == nil {
		writeJson(w, http.StatusUnauthorized, map[string]string{"error": "no sessions here"})
		return
	}
	v, err := sessions.Read(r.Context(), sessions.KeyOf(r.Header.Values("Cookie")))
	if err == nil {
		// Held to its person's standing, as every call is (§33.7).
		err = s.standing.check(r.Context(), v)
	}
	if errors.Is(err, auth.ErrUnavailable) {
		writeJson(w, http.StatusServiceUnavailable, map[string]string{"error": "cannot tell who is signed in right now"})
		return
	}
	if err != nil {
		writeJson(w, http.StatusUnauthorized, map[string]string{"error": "not signed in"})
		return
	}
	id, err := pdid.Parse(v.Id)
	if err != nil {
		writeJson(w, http.StatusUnauthorized, map[string]string{"error": "not signed in"})
		return
	}
	h, err := s.Ungated.Holder().Get(r.Context(), api.HolderGetRequest_builder{
		Ref:    api.HolderRef_builder{Id: id.Bytes()}.Build(),
		Select: api.HolderSelect_builder{All: z.Ptr(true), Tenant: api.TenantSelect_builder{All: z.Ptr(true)}.Build()}.Build(),
	}.Build())
	if err != nil {
		writeJson(w, http.StatusUnauthorized, map[string]string{"error": "not signed in"})
		return
	}
	tenant, _ := pdid.From(h.GetTenant().GetId())
	writeJson(w, http.StatusOK, Who{
		Id: id.String(), Tenant: h.GetTenant().GetAlias(), Alias: h.GetAlias(), Name: h.GetName(),
		Who: "@" + h.GetTenant().GetAlias() + "/" + h.GetAlias(), Identity: authsession.IdentityOf(v),
		Sso: v.Held[authoidc.HeldIdToken] != "", Operator: s.mayOperate(r.Context(), surface, tenant, id) == nil,
	})
}

// mayOperate says whether a person may change things on a surface: where
// roster says what people may change, whether it grants them all of Shale
// -- on the cluster surface as a person of the operators' tenant -- and
// otherwise, on the cluster surface, whether they are of the cluster
// tenant, and on the tenant surface, yes.
//
// This is who signs in to the cluster surface -- by password or through the
// issuer -- and the CLI, and whom the console shows as an operator. The
// cluster policy asks the same of every call there (§33.1), so a session
// that reached the cluster surface some other way is no wider; on the
// tenant surface a narrower grant is still a grant, decided per method.
func (s *Server) mayOperate(ctx context.Context, surface Surface, tenant, holder pdid.Id) error {
	if s.Operators != nil {
		var is bool
		var err error
		if surface == SurfaceCluster {
			is, err = s.Operators.Operates(ctx, tenant, holder)
		} else {
			is, err = s.Operators.Administers(ctx, tenant, holder)
		}
		if err != nil {
			return fmt.Errorf("cannot tell what roster grants you right now: %w", err)
		}
		if !is {
			if surface == SurfaceCluster {
				return fmt.Errorf("not an operator: roster does not grant you %s as a person of @%s", identity.Everything, s.Operators.TenantAlias())
			}

			return fmt.Errorf("not an operator: roster does not grant you %s", identity.Everything)
		}

		return nil
	}
	if surface == SurfaceTenant {
		return nil
	}
	if s.ClusterTenant.IsZero() || tenant != s.ClusterTenant {
		return errors.New("not an operator: the cluster API serves cluster operators")
	}

	return nil
}

// ssoPerson is who a `sub` is, at roster, refreshed into Shale's rows by
// the caller.
func (s *Server) ssoPerson(ctx context.Context, sub string) (identity.Person, error) {
	if s.Identity == nil {
		return identity.Person{}, identity.ErrNoPerson
	}

	return s.Identity.ById(ctx, sub)
}

func writeJson(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// page is what a person sees when a sign-in did not end in the console:
// one sentence and a way back.
func page(w http.ResponseWriter, status int, title, text, back string) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	fmt.Fprintf(w, `<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>shale</title>
<style>body{font:15px/1.6 system-ui,sans-serif;max-width:32rem;margin:15vh auto;padding:0 1rem}</style>
<h1>%s</h1><p>%s</p><p><a href="%s">Back to the console</a></p>`, html.EscapeString(title), html.EscapeString(text), html.EscapeString(back))
}
