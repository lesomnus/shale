package identity

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"

	"golang.org/x/oauth2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/lesomnus/payday/auth"
	"github.com/lesomnus/payday/pdid"
	"github.com/lesomnus/roster/relying"
	"github.com/lesomnus/roster/rstr"
	"github.com/lesomnus/roster/standing"
)

// PrefixPersonKey is how a person's key for Shale is told apart from every
// other bearer before roster is asked anything: roster mints a key of a
// tenant's people, for roster itself or for an app (`ApiKey.app`), with
// this prefix (roster's `server/keys`). Which app it is for is roster's to
// say, at `Introspect`.
const PrefixPersonKey = prefixTenantKey

// ErrNoKey is a key roster answers to Shale in no tenant this deployment
// serves: never minted, ended, of somebody suspended or erased, a key of
// roster's own, or a key for another app. roster says the same
// `no such token` of each, and so does this.
var ErrNoKey = errors.New("no such key for Shale")

// BearerConfig is the issuer whose access tokens are taken beside roster's
// keys; the zero value takes keys alone.
type BearerConfig struct {
	// Issuer, Audience and ClientId are `relying.ApiConfig`'s: the tokens
	// are for Audience, and issued to ClientId and no other client.
	Issuer   string
	Audience string
	ClientId string
	// Http is what the issuer is asked with; nil is the usual client.
	Http *http.Client
}

// Bearers says who a bearer a person presents is: a key of roster's for
// Shale (`rt_`) or, with an issuer, an access token of the command line's.
// What either has to be, and when it is refused, is roster's to say
// (`relying.Api`).
//
// `relying.Api` asks roster as an app in one tenant, and Shale may serve
// several, so each asking carries which tenant it is made in. Somebody is of
// one tenant and is only ever asked about there, which is why one
// [relying.Api], and what it keeps of each person, serves them all.
type Bearers struct {
	s        *Store
	h        auth.Handler
	accounts *standing.Accounts

	mu sync.Mutex
	// of is the tenant each person a token named was found in.
	of map[pdid.Id]string
}

// Bearers makes the reader of bearers over this connection to roster.
func (s *Store) Bearers(ctx context.Context, c BearerConfig) (*Bearers, error) {
	b := &Bearers{s: s, of: map[pdid.Id]string{}}
	var err error
	if b.accounts, err = standing.New(standing.Config{Conn: s.conn, As: b.as, Log: s.log}); err != nil {
		return nil, err
	}
	v := relying.ApiConfig{
		Conn: s.conn, As: b.as, Accounts: b.accounts,
		// Shale keeps what roster said of a key itself, for
		// `auth.operators.ttl` (cmd/keys.go).
		KeyCache: &relying.KeyCache{},
		Issuer:   c.Issuer, Audience: c.Audience,
	}
	if c.Issuer != "" {
		v.ClientIDs = []string{c.ClientId}
	}
	if c.Http != nil {
		ctx = context.WithValue(ctx, oauth2.HTTPClient, c.Http)
	}
	if b.h, err = relying.Api(ctx, v); err != nil {
		return nil, err
	}

	return b, nil
}

type (
	askedInKey    struct{}
	askedAboutKey struct{}
)

// as is the context roster is asked with: as Shale in the tenant the asking
// is made in, or in the tenant of the person a token named. The latter is
// looked for here, after the token was verified, so that nobody's word but
// the issuer's has roster asked about anybody.
func (b *Bearers) as(ctx context.Context) (context.Context, error) {
	if t, ok := ctx.Value(askedInKey{}).(string); ok {
		return b.s.as(ctx, t)
	}
	holder, _ := ctx.Value(askedAboutKey{}).(pdid.Id)
	t, err := b.tenantOf(ctx, holder)
	if err != nil {
		return nil, err
	}

	return b.s.as(ctx, t)
}

// tenantOf is the tenant served here that has a person. Somebody none of
// them has is asked about in the first, which answers that it does not.
func (b *Bearers) tenantOf(ctx context.Context, holder pdid.Id) (string, error) {
	tenants, err := b.s.Tenants(ctx)
	if err != nil {
		return "", err
	}
	if len(tenants) == 0 {
		return "", ErrNoTenant
	}
	if len(tenants) == 1 {
		return tenants[0], nil
	}
	b.mu.Lock()
	known, ok := b.of[holder]
	b.mu.Unlock()
	if ok && slices.Contains(tenants, known) {
		return known, nil
	}
	slices.Sort(tenants)
	for _, t := range tenants {
		as, err := b.s.as(ctx, t)
		if errors.Is(err, ErrNoTenant) {
			continue
		}
		if err != nil {
			return "", err
		}
		switch _, err := b.s.standing(as, holder); {
		case errors.Is(err, ErrNoPerson):
			continue
		case err != nil:
			return "", err
		}
		b.mu.Lock()
		b.of[holder] = t
		b.mu.Unlock()

		return t, nil
	}

	return tenants[0], nil
}

// Token is who the access token a call carries names, and is asked only
// where there is an issuer.
func (b *Bearers) Token(ctx context.Context, token string) (auth.Identity, error) {
	return b.h.Handle(presenting(context.WithValue(ctx, askedAboutKey{}, subjectOf(token)), token))
}

// subjectOf is the person a JWT says it is about, unverified: where to ask
// about them, and nothing else, is decided by it.
func subjectOf(token string) pdid.Id {
	vs := strings.Split(token, ".")
	if len(vs) != 3 {
		return pdid.Nil
	}
	b, err := base64.RawURLEncoding.DecodeString(vs[1])
	if err != nil {
		return pdid.Nil
	}
	var v struct {
		Sub string `json:"sub"`
	}
	if err := json.Unmarshal(b, &v); err != nil {
		return pdid.Nil
	}
	id, err := pdid.Parse(v.Sub)
	if err != nil {
		return pdid.Nil
	}

	return id
}

// Key is who a person's key for Shale acts as, and what it allows: the
// holder, their tenant, the key's methods, its end and its scope
// (`Identity.Scope`, the word Shale had roster keep on the key, empty for
// none), and which key (`Identity.CredentialId`). A key that is a sign-in at
// a terminal and names no method is its whole person; any other key that
// names none allows nothing.
//
// A key names no tenant, and Shale's deployment key holds nothing without
// `roster-at`, so it is asked in each tenant this deployment serves until
// one of them answers somebody. Where the configuration says the tenant -- a
// tenant key, or the tenant keys -- that is one asking. A roster that could
// not be asked is [auth.ErrUnavailable], whatever the other tenants would
// have said, since one of them may have been the key's.
func (b *Bearers) Key(ctx context.Context, token string) (auth.Identity, error) {
	if !strings.HasPrefix(token, PrefixPersonKey) {
		return auth.Identity{}, ErrNoKey
	}
	tenants, err := b.s.Tenants(ctx)
	if err != nil {
		return auth.Identity{}, fmt.Errorf("%w: roster: the tenants served here: %w", auth.ErrUnavailable, err)
	}
	slices.Sort(tenants)
	ctx = presenting(ctx, token)
	for _, t := range tenants {
		if _, err := b.s.as(ctx, t); errors.Is(err, ErrNoTenant) {
			continue
		}
		id, err := b.h.Handle(context.WithValue(ctx, askedInKey{}, t))
		switch {
		case err == nil:
			return id, nil
		case errors.Is(err, auth.ErrUnknownToken):
			continue
		case errors.Is(err, auth.ErrUnavailable) || status.Code(err) != codes.Unauthenticated:
			// A PermissionDenied is Shale's key not allowed Introspect in
			// that tenant (`app install --allow`), and is the operator's to
			// mend, not the caller's.
			return auth.Identity{}, fmt.Errorf("%w: roster: a key in %s: %w", auth.ErrUnavailable, t, err)
		}

		// The key is somebody's, whom roster lets in nowhere just now.
		return auth.Identity{}, err
	}

	return auth.Identity{}, ErrNoKey
}

// presenting is a call that presents one bearer and nothing else.
func presenting(ctx context.Context, token string) context.Context {
	return metadata.NewIncomingContext(ctx, metadata.Pairs(auth.Header, auth.BearerScheme+" "+token))
}

// Recheck forgets what roster said of a person: it said something new.
func (b *Bearers) Recheck(holder pdid.Id) { b.accounts.Recheck(holder) }

// TakesPassword says whether a tenant signs its people in with a password at
// roster (its `config.password`).
func (s *Store) TakesPassword(ctx context.Context, tenant string) (bool, error) {
	id, _, err := s.Tenant(ctx, tenant)
	if err != nil {
		return false, err
	}
	as, err := s.as(ctx, tenant)
	if err != nil {
		return false, err
	}
	v, err := rstr.NewTenantServiceClient(s.conn).Get(as, rstr.TenantGetRequest_builder{Ref: rstr.TenantRef_builder{Id: id.Bytes()}.Build()}.Build())
	if err != nil {
		return false, fmt.Errorf("roster: %w", err)
	}

	return v.OffersPassword(), nil
}
