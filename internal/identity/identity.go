// Package identity is who somebody is, which roster answers (§33.1).
//
// The tenants and the people in them are roster's rows; Shale's are
// anchored on the same identifiers and made on demand when a person roster
// vouched for first arrives. A password is checked where it is held and
// never here. roster is a deployment of its own that this one reaches over
// the wire, and only its client is linked here: Shale runs no roster of its
// own, so people, tenants and their passwords are made at roster, by its
// operator and the tenants' administrators.
//
// Shale talks to it as the holder `shale` in each tenant it serves, an app
// installed there, holding the role of roster's that lets it check a
// password, read a person, and ask what roster grants them -- which is
// Shale's own roles, of the app Shale (#321). The key the operator hands
// over says how (roster's `docs/apps.md`): a deployment key is answered as
// the holder each tenant nominated for it, a tenant key as the holder it
// hangs on.
package identity

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"time"
	"uuid"

	"github.com/lesomnus/z"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/lesomnus/payday/auth"
	"github.com/lesomnus/payday/pdid"

	"github.com/lesomnus/roster/rstr"
)

// Config is `auth.roster` (§36.1).
type Config struct {
	// None is no identity store at all, which no file says: the page's
	// sandbox, which makes its people's rows itself and signs them in with
	// the plain header of development mode (wasm/main.go, #154).
	None bool `yaml:"-"`
	// Addr is roster's data plane, which every deployment names: Shale
	// runs no roster of its own.
	Addr string `yaml:"addr"`
	// Insecure dials roster in plaintext, for a lab.
	Insecure bool `yaml:"insecure"`
	// CaFile pins the CA roster's certificate chains to; empty is the
	// system pool.
	CaFile string `yaml:"ca_file"`
	// Key is the one key Shale acts with at roster: `env:NAME`,
	// `file:PATH`, or the key itself. Its prefix says what it is, the way
	// roster reads it (roster's `docs/apps.md`, *One client for all three*):
	//
	//   - `rk_`, a deployment key a roster operator minted on roster's
	//     control plane. The tenants it serves are the ones that
	//     **nominated** it -- `NominationService.List`, asked as the key,
	//     answers its own and nobody else's -- and every call names its
	//     tenant beside the key with `roster-at`, which roster answers as
	//     the holder that tenant nominated. So a tenant is served by
	//     `roster app install` at roster, and not by anything here.
	//   - `rt_`, a tenant key: one tenant, the key's own.
	Key string `yaml:"key"`
	// Keys are tenant keys (`rt_`) by the tenant's alias, one per tenant
	// it serves: a deployment holding a key each of several tenants minted
	// for it, which is roster's shape C held several times. A tenant with
	// no key here is one this deployment does not serve, whatever roster
	// holds. Not together with Key.
	Keys map[string]string `yaml:"keys"`
	// Account is roster's account app, its front door, by its base URL as
	// this server reaches it (`https://account.example.com`): where a
	// person's key for Shale is made from the console, as a terminal's
	// sign-in for one key (§33.1). The name it is reached by is the one
	// roster serves the tenant at (a `Host` of the tenant's at roster),
	// which is how the account app tells whose front door a request is;
	// and where the person is sent to say yes is the address the account
	// app answers (its `account.base`, or this one). Its deployment turns
	// the terminal's sign-in on (`account.terminal`). Empty is no key made
	// from here; listing and ending them need none.
	Account string `yaml:"account"`
}

// Agent is the alias of the holder Shale acts as in every tenant.
const Agent = "shale"

// The prefixes a key is read by, the way roster reads them.
const (
	prefixDeploymentKey = "rk_"
	prefixTenantKey     = "rt_"
)

// ServedTtl is how long the tenants an `rk_` serves are believed before
// roster is asked again. A key cannot watch its nominations, so a tenant
// that nominates it is found at the next asking -- or at once when one of
// its people arrives, since a tenant that is not known is asked about
// again, at most once per [servedRetry].
const ServedTtl = time.Minute

// servedRetry is how soon roster is asked again about the tenants an
// `rk_` serves, after it was asked for any reason.
const servedRetry = 5 * time.Second

// Person is who roster said somebody is: the identifiers Shale's rows are
// anchored on, and the names to make them with.
type Person struct {
	Id     pdid.Id
	Tenant pdid.Id
	Alias  string
	Name   string

	TenantAlias string
	TenantName  string
}

var (
	// ErrRefused is a wrong password, or nobody by that name: one answer
	// for both, as roster gives it.
	ErrRefused = errors.New("refused")
	// ErrNoTenant is a tenant this deployment does not serve: roster
	// answers for it with no key of this deployment's.
	ErrNoTenant = errors.New("no such tenant here")
	// ErrNoPerson is nobody by that name in a tenant this deployment serves.
	ErrNoPerson = errors.New("no such person")
)

// Locked is a refusal that says when the account opens again.
type Locked struct{ Until time.Time }

func (e Locked) Error() string      { return "locked until " + e.Until.UTC().Format(time.RFC3339) }
func (Locked) Is(target error) bool { return target == ErrRefused }

// Store is the connection to roster.
type Store struct {
	cfg  Config
	log  *slog.Logger
	conn *grpc.ClientConn
	// key is the one key, where one was given.
	key string
	// keys are the tenant keys, by tenant alias, where several were given.
	keys map[string]string

	// account is roster's account app, where one is named.
	account *accountClient

	// now is the clock, for the tests.
	now func() time.Time

	// What roster said about tenants, kept: for an `rk_` the tenants that
	// nominated it and when that was asked, for an `rt_` the key's own,
	// and for any tenant met the alias it goes by.
	tmu       sync.Mutex
	served    map[string]pdid.Id
	servedAt  time.Time
	asked     time.Time
	servedErr error
	own       string
	aliases   map[pdid.Id]string
}

// ErrNoRoster is a configuration that names no roster: Shale runs none of
// its own, so a deployment says where it is.
var ErrNoRoster = errors.New("auth.roster.addr: Shale runs no roster of its own; name the roster this deployment reaches, with auth.roster.key or auth.roster.keys for what it acts with there")

// Open connects to roster. Nothing is asked of it yet: a roster that is
// not up is said by the first call that needs it.
func Open(cfg Config, log *slog.Logger) (*Store, error) {
	if log == nil {
		log = slog.Default()
	}
	if cfg.Addr == "" {
		return nil, ErrNoRoster
	}
	if cfg.Key == "" && len(cfg.Keys) == 0 {
		return nil, errors.New("auth.roster: no key -- auth.roster.key (a deployment key, rk_, or a tenant key, rt_) or auth.roster.keys (a tenant key per tenant)")
	}
	s := &Store{cfg: cfg, log: log, aliases: map[pdid.Id]string{}, now: time.Now}
	if cfg.Account != "" {
		a, err := newAccountClient(cfg)
		if err != nil {
			return nil, err
		}
		s.account = a
	}
	if cfg.Key != "" && len(cfg.Keys) > 0 {
		return nil, errors.New("auth.roster: key or keys, not both -- one deployment key, or a tenant key per tenant")
	}
	if cfg.Key != "" {
		v, err := resolveRef(cfg.Key)
		if err != nil {
			return nil, fmt.Errorf("auth.roster.key: %w", err)
		}
		if !strings.HasPrefix(v, prefixDeploymentKey) && !strings.HasPrefix(v, prefixTenantKey) {
			return nil, fmt.Errorf("auth.roster.key: neither %s nor %s, which is how roster says what a key is", prefixDeploymentKey, prefixTenantKey)
		}
		s.key = v
	}
	keys := map[string]string{}
	for tenant, ref := range cfg.Keys {
		v, err := resolveRef(ref)
		if err != nil {
			return nil, fmt.Errorf("auth.roster.keys.%s: %w", tenant, err)
		}
		if strings.HasPrefix(v, prefixDeploymentKey) {
			// Answered as a tenant's nominated holder only beside
			// `roster-at`, and one key serves every tenant that nominated
			// it: one key is what says so.
			return nil, fmt.Errorf("auth.roster.keys.%s: a deployment key (%s) is auth.roster.key, which serves every tenant that nominated it", tenant, prefixDeploymentKey)
		}
		keys[tenant] = v
	}
	s.keys = keys
	var creds credentials.TransportCredentials
	switch {
	case cfg.Insecure:
		creds = insecure.NewCredentials()
	case cfg.CaFile != "":
		pem, err := os.ReadFile(cfg.CaFile)
		if err != nil {
			return nil, fmt.Errorf("auth.roster.ca_file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("auth.roster.ca_file: %s holds no certificate", cfg.CaFile)
		}
		creds = credentials.NewTLS(&tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12})
	default:
		creds = credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})
	}
	conn, err := grpc.NewClient(cfg.Addr, grpc.WithTransportCredentials(creds))
	if err != nil {
		return nil, fmt.Errorf("auth.roster.addr: %w", err)
	}
	s.conn = conn
	switch {
	case strings.HasPrefix(s.key, prefixDeploymentKey):
		log.Info("identity: roster", "addr", cfg.Addr, "key", "deployment key; the tenants that nominated it")
	case s.key != "":
		log.Info("identity: roster", "addr", cfg.Addr, "key", "tenant key; its own tenant")
	default:
		log.Info("identity: roster", "addr", cfg.Addr, "tenants", len(keys))
	}

	return s, nil
}

// resolveRef reads a key reference: `env:NAME`, `file:PATH`, or the
// value itself.
func resolveRef(ref string) (string, error) {
	switch {
	case strings.HasPrefix(ref, "env:"):
		v := os.Getenv(ref[4:])
		if v == "" {
			return "", fmt.Errorf("%s is not set", ref[4:])
		}

		return strings.TrimSpace(v), nil
	case strings.HasPrefix(ref, "file:"):
		b, err := os.ReadFile(ref[5:])
		if err != nil {
			return "", err
		}

		return strings.TrimSpace(string(b)), nil
	}

	return strings.TrimSpace(ref), nil
}

// Close ends the connection.
func (s *Store) Close() error {
	if s == nil || s.conn == nil {
		return nil
	}

	return s.conn.Close()
}

// as is a context that calls roster as Shale's holder in a tenant: the
// holder a tenant nominated for an `rk_`, or the holder a tenant key hangs
// on.
func (s *Store) as(ctx context.Context, tenant string) (context.Context, error) {
	switch {
	case strings.HasPrefix(s.key, prefixDeploymentKey):
		ok, err := s.serves(ctx, tenant)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, fmt.Errorf("%w: %s did not nominate this deployment's key", ErrNoTenant, tenant)
		}

		return s.at(ctx, rstr.AtTenant(tenant)), nil
	case s.key != "":
		own, err := s.ownTenant(ctx)
		if err != nil {
			return nil, err
		}
		if own != tenant {
			return nil, fmt.Errorf("%w: %s, and this deployment's tenant key is @%s's", ErrNoTenant, tenant, own)
		}

		return auth.BearerProvider(s.key).Provide(ctx), nil
	}
	key, ok := s.keys[tenant]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrNoTenant, tenant)
	}

	return auth.BearerProvider(key).Provide(ctx), nil
}

// at is a context whose calls carry the deployment key and say which
// tenant they are about: `roster-at` ([rstr.HeaderAt]),
// which roster answers as the holder that tenant nominated for the key.
// Written `@` and the tenant, the way a caller with no name of its own to
// give names one.
func (s *Store) at(ctx context.Context, at string) context.Context {
	return metadata.AppendToOutgoingContext(auth.BearerProvider(s.key).Provide(ctx), rstr.HeaderAt, at)
}

// serves says whether a tenant nominated this deployment's `rk_`, asking
// roster again when what is known is [ServedTtl] old, or when the tenant
// is not known and roster was not asked a moment ago.
//
// An answer that is out of date widens nothing: roster finds the
// nomination again on every call that names the tenant, and refuses one
// that has ended.
func (s *Store) serves(ctx context.Context, tenant string) (bool, error) {
	s.tmu.Lock()
	defer s.tmu.Unlock()
	now := s.now()
	_, ok := s.served[tenant]
	known := s.served != nil
	switch {
	case known && ok && now.Sub(s.servedAt) < ServedTtl:
		return true, nil
	case now.Sub(s.asked) < servedRetry:
		// Asked a moment ago, whatever it answered: that stands, so a
		// roster that is down is not asked once per call.
		if !known {
			return false, s.servedErr
		}

		return ok, nil
	}
	if err := s.nominations(ctx, now); err != nil {
		s.servedErr = err
		if !known {
			return false, err
		}
		s.log.WarnContext(ctx, "identity: roster did not say which tenants nominated this key; the last answer stands", "err", err.Error())

		return ok, nil
	}
	_, ok = s.served[tenant]

	return ok, nil
}

// nominations asks roster which tenants nominated this deployment's key,
// and what each is called. The tenant lock is held.
//
// `NominationService.List` asked as the key, naming no tenant, answers the
// key's own nominations and nobody else's (roster's
// `server/core/nomination.go`); it is the one method the key holds as
// itself. A nomination names its tenant by identifier, and the alias is
// asked in that tenant, as the holder it nominated.
//
// The list is read for each nomination's tenant and nothing else: a tenant
// selected with nothing named is its identifier alone. Not the
// nomination's name, which roster declares personal, since nothing here
// uses it, and an answer that carries it is a row of roster's access
// record every time Shale asks which tenants it serves.
func (s *Store) nominations(ctx context.Context, now time.Time) error {
	s.asked = now
	as := auth.BearerProvider(s.key).Provide(ctx)
	var ids []pdid.Id
	after := ""
	for {
		res, err := rstr.NewNominationServiceClient(s.conn).List(as, rstr.NominationListRequest_builder{
			Size:   100,
			After:  after,
			Select: rstr.NominationSelect_builder{Tenant: rstr.TenantSelect_builder{}.Build()}.Build(),
		}.Build())
		if err != nil {
			return fmt.Errorf("roster: the tenants that nominated this key: %w", err)
		}
		for _, n := range res.GetItems() {
			id, err := pdid.From(n.GetTenant().GetId())
			if err != nil {
				return fmt.Errorf("roster: a nomination's tenant: %w", err)
			}
			ids = append(ids, id)
		}
		if after = res.GetNext(); after == "" || len(res.GetItems()) == 0 {
			break
		}
	}

	served := make(map[string]pdid.Id, len(ids))
	for _, id := range ids {
		alias, ok := s.aliases[id]
		if !ok {
			v, err := rstr.NewTenantServiceClient(s.conn).Get(s.at(ctx, rstr.AtTenant(id.String())),
				rstr.TenantGetRequest_builder{Ref: rstr.TenantRef_builder{Id: id.Bytes()}.Build()}.Build())
			if err != nil {
				return fmt.Errorf("roster: tenant %s: %w", id, err)
			}
			alias = v.GetAlias()
			s.aliases[id] = alias
		}
		served[alias] = id
	}
	s.served, s.servedAt = served, now

	return nil
}

// ownTenant is the tenant an `rt_` is a key of, asked once: roster's
// answer to who the key is (`MeService.Get`), and that tenant's alias.
func (s *Store) ownTenant(ctx context.Context) (string, error) {
	s.tmu.Lock()
	defer s.tmu.Unlock()
	if s.own != "" {
		return s.own, nil
	}
	as := auth.BearerProvider(s.key).Provide(ctx)
	me, err := rstr.NewMeServiceClient(s.conn).Get(as, rstr.MeGetRequest_builder{}.Build())
	if err != nil {
		return "", fmt.Errorf("roster: whose this key is: %w", err)
	}
	id, err := pdid.From(me.GetTenant())
	if err != nil {
		return "", fmt.Errorf("roster: whose this key is: %w", err)
	}
	t, err := rstr.NewTenantServiceClient(s.conn).Get(as, rstr.TenantGetRequest_builder{Ref: rstr.TenantRef_builder{Id: id.Bytes()}.Build()}.Build())
	if err != nil {
		return "", fmt.Errorf("roster: tenant %s: %w", id, err)
	}
	s.own = t.GetAlias()
	s.aliases[id] = s.own

	return s.own, nil
}

// Tenants is what this deployment serves: the tenants that nominated its
// deployment key, its tenant key's own, or the tenants it holds keys for.
func (s *Store) Tenants(ctx context.Context) ([]string, error) {
	switch {
	case strings.HasPrefix(s.key, prefixDeploymentKey):
		s.tmu.Lock()
		defer s.tmu.Unlock()
		if now := s.now(); now.Sub(s.servedAt) >= ServedTtl && now.Sub(s.asked) >= servedRetry {
			if err := s.nominations(ctx, now); err != nil {
				s.servedErr = err
				if s.served == nil {
					return nil, err
				}
				// What was known a minute ago is still the best answer,
				// and a later call asks again.
				s.log.WarnContext(ctx, "identity: roster did not say which tenants nominated this key; the last answer stands", "err", err.Error())
			}
		} else if s.served == nil {
			return nil, s.servedErr
		}

		return slices.Sorted(maps.Keys(s.served)), nil
	case s.key != "":
		own, err := s.ownTenant(ctx)
		if err != nil {
			return nil, err
		}

		return []string{own}, nil
	}
	vs := make([]string, 0, len(s.keys))
	for t := range s.keys {
		vs = append(vs, t)
	}

	return vs, nil
}

// alias is the alias of a tenant this deployment serves, by identifier.
func (s *Store) alias(ctx context.Context, tenant pdid.Id) (string, error) {
	s.tmu.Lock()
	v, ok := s.aliases[tenant]
	s.tmu.Unlock()
	if ok {
		return v, nil
	}
	ts, err := s.Tenants(ctx)
	if err != nil {
		return "", err
	}
	for _, t := range ts {
		id, _, err := s.Tenant(ctx, t)
		if err != nil {
			return "", err
		}
		if id == tenant {
			return t, nil
		}
	}

	return "", fmt.Errorf("%w: %s", ErrNoTenant, tenant)
}

// Reaches is what roster grants a person of a tenant this deployment
// serves, across the whole of it: `HolderService.Reaches`' `everywhere`
// (§33.1). Not its `methods`, which is the gate's union -- roster's own
// wall narrows that for a grant bound at one of roster's sites or held in
// a team, and Shale has no such narrowing to apply, so reading it would
// hand that grant everywhere. A person roster does not have holds nothing.
func (s *Store) Reaches(ctx context.Context, tenant, holder pdid.Id) ([]string, error) {
	alias, err := s.alias(ctx, tenant)
	if err != nil {
		return nil, err
	}
	as, err := s.as(ctx, alias)
	if err != nil {
		return nil, err
	}
	v, err := rstr.NewHolderServiceClient(s.conn).Reaches(as, rstr.HolderReachesRequest_builder{
		Ref: rstr.HolderRef_builder{Id: holder.Bytes()}.Build(),
	}.Build())
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return nil, nil
		}

		return nil, fmt.Errorf("roster: %w", err)
	}

	return v.GetEverywhere(), nil
}

// Verify checks a person's password with roster and answers who they are.
func (s *Store) Verify(ctx context.Context, tenant, alias, password string) (Person, error) {
	as, err := s.as(ctx, tenant)
	if err != nil {
		return Person{}, err
	}
	res, err := rstr.NewVouchServiceClient(s.conn).Verify(as, rstr.VouchVerifyRequest_builder{
		Who:    rstr.VouchWho_builder{Tenant: rstr.VouchTenant_builder{Alias: z.Ptr(tenant)}.Build(), Alias: alias}.Build(),
		Kind:   "password",
		Secret: []byte(password),
	}.Build())
	if err != nil {
		return Person{}, fmt.Errorf("roster: %w", err)
	}
	if !res.GetOk() {
		if t := res.GetDateUnlocked(); t != nil {
			return Person{}, Locked{Until: t.AsTime()}
		}

		return Person{}, ErrRefused
	}
	id, err := pdid.From(res.GetHolder())
	if err != nil {
		return Person{}, err
	}

	return s.person(as, rstr.HolderRef_builder{Id: id.Bytes()}.Build())
}

// Lookup is a person by name, with nothing checked: for a caller some
// other credential already vouched for.
func (s *Store) Lookup(ctx context.Context, tenant, alias string) (Person, error) {
	as, err := s.as(ctx, tenant)
	if err != nil {
		return Person{}, err
	}

	return s.person(as, rstr.HolderRef_builder{
		Slug: rstr.HolderRefBySlug_builder{Alias: z.Ptr(alias), Tenant: rstr.TenantRef_builder{Alias: z.Ptr(tenant)}.Build()}.Build(),
	}.Build())
}

// ById is the person an issuer's `sub` names (§33.1): roster's `sub` is a
// `Holder.id`, so it is looked up as one, with the key of each tenant this
// deployment serves until one of them has it. Somebody in no tenant served
// here is nobody, whatever the issuer vouched for: ErrNoPerson. A tenant
// key that does not see them answers NotFound through the wall, which is
// the same answer.
func (s *Store) ById(ctx context.Context, sub string) (Person, error) {
	id, err := uuid.Parse(sub)
	if err != nil {
		return Person{}, fmt.Errorf("%w: %q is not roster's identifier", ErrNoPerson, sub)
	}
	tenants, err := s.Tenants(ctx)
	if err != nil {
		return Person{}, err
	}
	slices.Sort(tenants)
	for _, t := range tenants {
		as, err := s.as(ctx, t)
		if err != nil {
			if errors.Is(err, ErrNoTenant) {
				continue
			}

			return Person{}, err
		}
		p, err := s.person(as, rstr.HolderRef_builder{Id: id[:]}.Build())
		if errors.Is(err, ErrNoPerson) {
			continue
		}

		return p, err
	}

	return Person{}, ErrNoPerson
}

func (s *Store) person(as context.Context, ref *rstr.HolderRef) (Person, error) {
	v, err := rstr.NewHolderServiceClient(s.conn).Get(as, rstr.HolderGetRequest_builder{
		Ref:    ref,
		Select: rstr.HolderSelect_builder{All: z.Ptr(true), Tenant: rstr.TenantSelect_builder{All: z.Ptr(true)}.Build()}.Build(),
	}.Build())
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return Person{}, ErrNoPerson
		}

		return Person{}, fmt.Errorf("roster: %w", err)
	}
	if v.GetDateDisabled() != nil {
		return Person{}, fmt.Errorf("%w: disabled", ErrRefused)
	}

	return personOf(v)
}

func personOf(v *rstr.Holder) (Person, error) {
	id, err := pdid.From(v.GetId())
	if err != nil {
		return Person{}, err
	}
	tenant, err := pdid.From(v.GetTenant().GetId())
	if err != nil {
		return Person{}, err
	}

	return Person{
		Id: id, Tenant: tenant, Alias: v.GetAlias(), Name: v.GetName(),
		TenantAlias: v.GetTenant().GetAlias(), TenantName: v.GetTenant().GetName(),
	}, nil
}

// Tenant is a tenant this deployment serves, by alias.
func (s *Store) Tenant(ctx context.Context, alias string) (id pdid.Id, name string, err error) {
	as, err := s.as(ctx, alias)
	if err != nil {
		return pdid.Nil, "", err
	}
	v, err := rstr.NewTenantServiceClient(s.conn).Get(as, rstr.TenantGetRequest_builder{
		Ref: rstr.TenantRef_builder{Alias: z.Ptr(alias)}.Build(),
	}.Build())
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return pdid.Nil, "", fmt.Errorf("%w: %s", ErrNoTenant, alias)
		}

		return pdid.Nil, "", fmt.Errorf("roster: %w", err)
	}
	id, err = pdid.From(v.GetId())
	if err == nil {
		s.tmu.Lock()
		s.aliases[id] = alias
		s.tmu.Unlock()
	}

	return id, v.GetName(), err
}

// AddPerson makes a person in a tenant, at roster, with no way to sign in
// yet: a password, or an issuer's account, is roster's to give them.
// Shale's holder there is refused it unless roster's operator allowed it
// `/roster.HolderService/Add` (`roster app install --allow`).
func (s *Store) AddPerson(ctx context.Context, tenant, alias, name string) (Person, error) {
	as, err := s.as(ctx, tenant)
	if err != nil {
		return Person{}, err
	}
	v, err := rstr.NewHolderServiceClient(s.conn).Add(as, rstr.HolderAddRequest_builder{
		Tenant: rstr.TenantRef_builder{Alias: z.Ptr(tenant)}.Build(),
		Alias:  alias,
		Name:   name,
	}.Build())
	if err != nil {
		return Person{}, fmt.Errorf("roster: %w", err)
	}
	p, err := personOf(v)
	if err != nil {
		return Person{}, err
	}
	if p.TenantAlias == "" {
		p.TenantAlias = tenant
	}

	return p, nil
}

// Person names by identifiers what Shale's rows are made from; the rest
// of a person's facts stay roster's.
