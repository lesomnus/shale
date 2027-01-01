// Package testroster is roster for Shale's tests: a deployment of roster's
// own on a loopback port, set up the way an operator sets one up for Shale
// (`deploy/k8s/README.md`), which Shale reaches over the wire with a
// deployment key as it reaches any (§33.1). Shale runs no roster of its own,
// so a test that needs people needs this.
//
// It is roster itself, built from roster's `cmd` and `cli` as roster's
// `rostertest` builds its External, and not a double of roster's wire: what
// a test is answered is what a deployment will be. roster's server is linked
// into the tests that import this package and into nothing else -- Shale's
// binary links roster's client, `rstr`, alone.
//
// Three tenants are there from the start, each with Shale installed as an
// app (`roster app install --serves '/shale.*/*'`) and the deployment key
// nominated:
//
//   - **acme**, the customer, administered by `admin`;
//   - **cluster**, the cluster operators' tenant (`control.cluster_tenant`),
//     administered at roster by `admin` and with `ops` beside them;
//   - **globex**, a second customer, with nobody but its administrator at
//     roster until a test seats somebody there ([Roster.Seed]).
//
// Whoever administers a tenant at Shale's install holds all of Shale there
// (`--administer`), which is how a deployment has operators to begin with.
//
// What a test makes happen to people is made the way it is made at roster:
// over the wire, by the deployment's operator or the tenant's
// administrator, so roster's stream tells Shale of it as it would.
package testroster

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lesomnus/z"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/payday/auth"
	"github.com/lesomnus/payday/config"
	"github.com/lesomnus/payday/pdid"
	"github.com/lesomnus/payday/pdtest"

	rostercli "github.com/lesomnus/roster/cli"
	rostercmd "github.com/lesomnus/roster/cmd"
	"github.com/lesomnus/roster/rstr"
	"github.com/lesomnus/roster/server/keys"
)

// App is the alias Shale is installed under in each tenant, the holder
// roster answers its deployment key as there.
const App = "shale"

// Everything is all of Shale, the pattern Shale is installed serving.
const Everything = "/shale.*/*"

// OperatorRole is the role of Shale's a test binds somebody to for all of
// Shale ([Everything]), as a tenant's administrator binds one at roster.
const OperatorRole = "shale-operator"

// Allow is what Shale's holder may call at roster: what a deployment allows
// it (`deploy/k8s/README.md`), the stream that says when somebody is
// suspended or signed out everywhere, a tenant key's own tenant, checking a
// password, which a deployment whose people have passwords allows besides,
// and making a person, which one that makes them with `shale holder add`
// allows.
var Allow = []string{
	"/roster.HolderService/Get",
	"/roster.HolderService/Reaches",
	"/roster.HolderService/Add",
	"/roster.TenantService/Get",
	"/payday.TokenService/Introspect",
	"/roster.EmailService/List",
	"/roster.MailDomainService/List",
	"/roster.SyncService/Watch",
	"/roster.MeService/Get",
	"/roster.VouchService/Verify",
}

// Tenants are the tenants there from the start, and who administers each at
// Shale's install: a tenant and the cluster operators' tenant, what `shale
// init` made when roster ran in Shale's process. [New] adds more on asking.
var Tenants = map[string]string{
	"acme":    "admin",
	"cluster": "ops",
}

// operatorMethods are what the deployment's operator does over the wire.
var operatorMethods = []string{
	rstr.HolderService_Add_FullMethodName,
	rstr.HolderService_Get_FullMethodName,
	rstr.HolderService_Invalidate_FullMethodName,
	rstr.HolderService_Disable_FullMethodName,
	rstr.HolderService_Enable_FullMethodName,
	rstr.HolderService_Erase_FullMethodName,
	rstr.CredentialService_Issue_FullMethodName,
	rstr.CredentialService_Set_FullMethodName,
	rstr.TenantService_Get_FullMethodName,
}

// Person is who roster holds somebody to be, field for field Shale's
// `identity.Person`, which a test converts it to.
type Person struct {
	Id     pdid.Id
	Tenant pdid.Id
	Alias  string
	Name   string

	TenantAlias string
	TenantName  string
}

// Roster is the deployment.
type Roster struct {
	// Addr is where its data plane listens, plaintext: `auth.roster.addr`
	// with `auth.roster.insecure`.
	Addr string
	// Key is the deployment key every tenant nominated for Shale:
	// `auth.roster.key`.
	Key string

	// Server is the deployment in this process, for what is read at the
	// box: a write through it tells roster's stream nothing.
	Server *rostercmd.Server

	operator string
	conn     *grpc.ClientConn

	mu        sync.Mutex
	tenants   map[string]pdid.Id
	admins    map[string]string
	bindings  map[pdid.Id]string
	exchanges atomic.Int64
}

// New stands the deployment up, and stops it when the test ends: [Tenants],
// and `also`, each administered by its `admin`, with Shale installed in
// every one of them from the start. A tenant Shale is installed in later is
// one Shale finds only when it asks roster again, so a test names here the
// tenants it will need.
func New(t testing.TB, also ...string) *Roster {
	t.Helper()
	x := require.New(t)
	ctx := context.Background()

	drv, dsn := pdtest.DB(t)
	cdrv, cdsn := pdtest.DB(t)
	c := rostercmd.Config{
		Db:      config.DbConfig{Driver: drv, Dsn: dsn},
		Watch:   config.WatchConfig{Broker: config.BrokerMemory},
		Control: rostercmd.ControlConfig{Db: config.DbConfig{Driver: cdrv, Dsn: cdsn}},
	}
	k := rostercli.NewCmdInit(&c)
	k.Writer, k.ErrWriter = io.Discard, io.Discard
	x.NoError(k.Run(ctx, nil))
	box := c
	box.Client.As = "admin"

	tenants := maps.Clone(Tenants)
	for _, alias := range also {
		tenants[alias] = "admin"
	}
	r := &Roster{tenants: map[string]pdid.Id{}, admins: map[string]string{}, bindings: map[pdid.Id]string{}}
	s, err := rostercmd.Build(ctx, c)
	x.NoError(err)
	for _, alias := range slices.Sorted(maps.Keys(tenants)) {
		// The tenant arrives with its administrator, `admin`, bound to
		// everything roster serves there.
		v, err := s.Ungated.Tenant().Add(ctx, rstr.TenantAddRequest_builder{Alias: alias, Name: strings.ToUpper(alias)}.Build())
		x.NoError(err, "tenant %s", alias)
		r.tenants[alias], err = pdid.From(v.GetId())
		x.NoError(err)
		if who := tenants[alias]; who != "admin" {
			_, err := s.Ungated.Holder().Add(ctx, rstr.HolderAddRequest_builder{Tenant: tenantRef(r.tenants[alias]), Alias: who, Name: who}.Build())
			x.NoError(err, "@%s/%s", alias, who)
		}
	}
	x.NoError(s.Close())

	// Shale's deployment key: as itself it asks which tenants nominated it
	// and follows the sync stream, as deploy/k8s/README.md mints it; beside
	// roster-at it is the holder each tenant nominated, whatever its own
	// list says.
	r.Key, _, err = rostercli.ControlKey(ctx, &box, App, "", []string{
		rstr.NominationService_List_FullMethodName, rstr.SyncService_Watch_FullMethodName,
	}, nil)
	x.NoError(err)
	r.operator, _, err = rostercli.ControlKey(ctx, &box, "operator", "", operatorMethods, nil)
	x.NoError(err)

	r.Server, err = rostercmd.Build(ctx, c)
	x.NoError(err)
	t.Cleanup(func() { r.Server.Close() })
	for alias, admin := range tenants {
		_, err := rostercli.InstallApp(ctx, r.Server, rostercli.AppInstall{
			Name: App, Tenant: alias, Allow: Allow, Serves: []string{Everything}, Administer: []string{admin},
		})
		x.NoError(err, "installing Shale in %s", alias)
		// The tenant's administrator over the wire: the first person,
		// whom the tenant arrived with, holding all of roster there.
		first, err := r.holder(ctx, alias, "admin")
		x.NoError(err)
		v, err := r.Server.Ungated.ApiKey().Issue(ctx, rstr.ApiKeyIssueRequest_builder{
			Holder: holderRef(first), Alias: "test-admin", Methods: []string{"/roster.*/*"},
		}.Build())
		x.NoError(err)
		r.admins[alias] = v.GetToken()
	}

	g, err := r.Server.Grpc(ctx, rostercmd.Config{})
	x.NoError(err)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	x.NoError(err)
	go func() { _ = g.Serve(l) }()
	t.Cleanup(g.Stop)
	r.Addr = l.Addr().String()
	r.conn, err = grpc.NewClient(r.Addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	x.NoError(err)
	t.Cleanup(func() { r.conn.Close() })

	return r
}

// Tenant is a tenant's identifier, by alias.
func (r *Roster) Tenant(alias string) pdid.Id {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.tenants[alias]
}

// asOperator is a call by the deployment's operator.
func (r *Roster) asOperator(ctx context.Context) context.Context {
	return auth.BearerProvider(r.operator).Provide(ctx)
}

// asAdmin is a call by a tenant's administrator.
func (r *Roster) asAdmin(ctx context.Context, tenant string) (context.Context, error) {
	r.mu.Lock()
	key, ok := r.admins[tenant]
	r.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("testroster: no tenant %q", tenant)
	}

	return auth.BearerProvider(key).Provide(ctx), nil
}

// asShale is a call as Shale's holder in a tenant: the deployment key, and
// `roster-at` naming the tenant.
func (r *Roster) asShale(ctx context.Context, tenant string) context.Context {
	return metadata.AppendToOutgoingContext(auth.BearerProvider(r.Key).Provide(ctx), rstr.HeaderAt, rstr.AtTenant(tenant))
}

// holder is somebody of a tenant, by alias, read at the box.
func (r *Roster) holder(ctx context.Context, tenant, alias string) (pdid.Id, error) {
	v, err := r.Server.Ungated.Holder().Get(ctx, rstr.HolderGetRequest_builder{
		Ref:    rstr.HolderRef_builder{Slug: rstr.HolderRefBySlug_builder{Alias: z.Ptr(alias), Tenant: rstr.TenantRef_builder{Alias: z.Ptr(tenant)}.Build()}.Build()}.Build(),
		Select: rstr.HolderSelect_builder{}.Build(),
	}.Build())
	if err != nil {
		return pdid.Nil, err
	}

	return pdid.From(v.GetId())
}

// Lookup is somebody of a tenant, by alias, as Shale is answered them.
func (r *Roster) Lookup(ctx context.Context, tenant, alias string) (Person, error) {
	v, err := rstr.NewHolderServiceClient(r.conn).Get(r.asShale(ctx, tenant), rstr.HolderGetRequest_builder{
		Ref:    rstr.HolderRef_builder{Slug: rstr.HolderRefBySlug_builder{Alias: z.Ptr(alias), Tenant: rstr.TenantRef_builder{Alias: z.Ptr(tenant)}.Build()}.Build()}.Build(),
		Select: rstr.HolderSelect_builder{All: z.Ptr(true), Tenant: rstr.TenantSelect_builder{All: z.Ptr(true)}.Build()}.Build(),
	}.Build())
	if err != nil {
		return Person{}, err
	}

	return personOf(v, tenant)
}

func personOf(v *rstr.Holder, tenant string) (Person, error) {
	id, err := pdid.From(v.GetId())
	if err != nil {
		return Person{}, err
	}
	t, err := pdid.From(v.GetTenant().GetId())
	if err != nil {
		return Person{}, err
	}
	p := Person{Id: id, Tenant: t, Alias: v.GetAlias(), Name: v.GetName(), TenantAlias: v.GetTenant().GetAlias(), TenantName: v.GetTenant().GetName()}
	if p.TenantAlias == "" {
		p.TenantAlias = tenant
	}

	return p, nil
}

// AddPerson makes somebody in a tenant, by the operator, with no way to
// sign in yet: [Roster.SetPassword] gives them one.
func (r *Roster) AddPerson(ctx context.Context, tenant, alias, name string) (Person, error) {
	id := r.Tenant(tenant)
	if id == pdid.Nil {
		return Person{}, fmt.Errorf("testroster: no tenant %q", tenant)
	}
	v, err := rstr.NewHolderServiceClient(r.conn).Add(r.asOperator(ctx), rstr.HolderAddRequest_builder{
		Tenant: tenantRef(id), Alias: alias, Name: name,
	}.Build())
	if err != nil {
		return Person{}, fmt.Errorf("roster: %w", err)
	}
	h, err := pdid.From(v.GetId())
	if err != nil {
		return Person{}, err
	}

	return Person{Id: h, Tenant: id, Alias: alias, Name: name, TenantAlias: tenant, TenantName: strings.ToUpper(tenant)}, nil
}

// Seed seats somebody in a tenant as its administrator at roster, bound to
// the role that says everything roster serves there, with a password,
// answered: what a tenant's first administrator is.
func (r *Roster) Seed(ctx context.Context, tenant, alias string) (Person, string, error) {
	p, err := r.AddPerson(ctx, tenant, alias, alias)
	if err != nil {
		return Person{}, "", err
	}
	// The password before the binding: once they hold everything roster
	// serves, the operator, who does not, may not write their credential.
	v, err := rstr.NewCredentialServiceClient(r.conn).Issue(r.asOperator(ctx), rstr.CredentialIssueRequest_builder{
		Holder: holderRef(p.Id), Kind: "password",
	}.Build())
	if err != nil {
		return Person{}, "", fmt.Errorf("roster: %w", err)
	}
	as, err := r.asAdmin(ctx, tenant)
	if err != nil {
		return Person{}, "", err
	}
	role, err := rstr.NewRoleServiceClient(r.conn).Get(as, rstr.RoleGetRequest_builder{
		Ref: rstr.RoleRef_builder{Slug: rstr.RoleRefBySlug_builder{Alias: z.Ptr(rostercmd.Everyverb), Tenant: tenantRef(p.Tenant)}.Build()}.Build(),
	}.Build())
	if err != nil {
		return Person{}, "", fmt.Errorf("roster: %w", err)
	}
	if _, err := rstr.NewBindingServiceClient(r.conn).Add(as, rstr.BindingAddRequest_builder{
		Role: rstr.RoleRef_builder{Id: role.GetId()}.Build(), Holder: holderRef(p.Id),
	}.Build()); err != nil {
		return Person{}, "", fmt.Errorf("roster: %w", err)
	}

	return p, v.GetSecret(), nil
}

// SetPassword sets somebody's password to the one given. Over the wire
// roster writes only one's own (anybody else's is Issue, which picks it),
// so this goes to the server in process: a password is nothing Shale
// watches, so nothing is missed by skipping the stream.
func (r *Roster) SetPassword(ctx context.Context, tenant, alias, password string) error {
	h, err := r.holder(ctx, tenant, alias)
	if err != nil {
		return err
	}
	_, err = r.Server.Ungated.Credential().Set(ctx, rstr.CredentialSetRequest_builder{
		Holder: holderRef(h), Kind: "password", Secret: []byte(password),
	}.Build())

	return err
}

// Grant binds somebody of a tenant to a role naming methods, by the
// tenant's administrator, and answers the binding. The role is made when
// the tenant has none by that alias: a role of Shale's (`Role.app`) where
// the methods are Shale's, roster's where they are roster's -- a role is
// one app's, so one naming both is refused.
func (r *Roster) Grant(ctx context.Context, tenant, role string, methods []string, holder pdid.Id) (pdid.Id, error) {
	shales := 0
	for _, m := range methods {
		if strings.HasPrefix(m, "/shale.") {
			shales++
		}
	}
	if shales > 0 && shales < len(methods) {
		return pdid.Nil, fmt.Errorf("role @%s/%s: Shale's methods and roster's are two roles, one of each app", tenant, role)
	}
	as, err := r.asAdmin(ctx, tenant)
	if err != nil {
		return pdid.Nil, err
	}
	tref := rstr.TenantRef_builder{Alias: z.Ptr(tenant)}.Build()
	roles := rstr.NewRoleServiceClient(r.conn)
	v, err := roles.Get(as, rstr.RoleGetRequest_builder{
		Ref: rstr.RoleRef_builder{Slug: rstr.RoleRefBySlug_builder{Alias: z.Ptr(role), Tenant: tref}.Build()}.Build(),
	}.Build())
	if status.Code(err) == codes.NotFound {
		add := rstr.RoleAddRequest_builder{Tenant: tref, Alias: role, Name: role, Methods: methods}
		if shales > 0 {
			add.App = rstr.HolderRef_builder{Slug: rstr.HolderRefBySlug_builder{Alias: z.Ptr(App), Tenant: tref}.Build()}.Build()
		}
		v, err = roles.Add(as, add.Build())
	}
	if err != nil {
		return pdid.Nil, fmt.Errorf("role @%s/%s: %w", tenant, role, err)
	}
	b, err := rstr.NewBindingServiceClient(r.conn).Add(as, rstr.BindingAddRequest_builder{
		Role: rstr.RoleRef_builder{Id: v.GetId()}.Build(), Holder: holderRef(holder),
	}.Build())
	if err != nil {
		return pdid.Nil, fmt.Errorf("binding @%s/%s: %w", tenant, role, err)
	}
	id, err := pdid.From(b.GetId())
	if err != nil {
		return pdid.Nil, err
	}
	r.mu.Lock()
	r.bindings[id] = tenant
	r.mu.Unlock()

	return id, nil
}

// Ungrant takes a binding [Roster.Grant] made away.
func (r *Roster) Ungrant(ctx context.Context, binding pdid.Id) error {
	r.mu.Lock()
	tenant, ok := r.bindings[binding]
	r.mu.Unlock()
	if !ok {
		return errors.New("testroster: a binding Grant did not make")
	}
	as, err := r.asAdmin(ctx, tenant)
	if err != nil {
		return err
	}
	_, err = rstr.NewBindingServiceClient(r.conn).Erase(as, rstr.BindingRef_builder{Id: binding.Bytes()}.Build())

	return err
}

// Exchange is the exchange token an app of a tenant is issued for Shale
// (§33.8): roster's `DelegationService/Exchange`, asked as the app with a
// key of its own, naming Shale's holder in the tenant. The key names what
// it hands on beside the exchange, since roster holds the token to what
// the credential asking for it may call; whether the app may call the
// exchange at all is still its bindings' to say.
func (r *Roster) Exchange(ctx context.Context, tenant, app string, methods []string) (string, error) {
	as, err := r.asPerson(ctx, tenant, app, append([]string{rstr.DelegationService_Exchange_FullMethodName}, methods...))
	if err != nil {
		return "", err
	}
	v, err := rstr.NewDelegationServiceClient(r.conn).Exchange(as, rstr.DelegationExchangeRequest_builder{
		App:     rstr.HolderRef_builder{Slug: rstr.HolderRefBySlug_builder{Alias: z.Ptr(App), Tenant: rstr.TenantRef_builder{Alias: z.Ptr(tenant)}.Build()}.Build()}.Build(),
		Methods: methods,
	}.Build())
	if err != nil {
		return "", fmt.Errorf("roster: exchange: %w", err)
	}

	return v.GetToken(), nil
}

// Mint is a key of somebody's for Shale, as a sign-in at a terminal
// (`ApiKey.sign_in`) or not. Like rostertest's `SignInFor` it is written
// below the ports: over the wire only somebody signed in at a browser says
// that a key is their sign-in, and a key that names no method is written by
// nobody else.
func (r *Roster) Mint(t testing.TB, holder pdid.Id, signIn bool, methods ...string) string {
	t.Helper()
	ctx := t.Context()
	h, err := r.Server.Ungated.Holder().Get(ctx, rstr.HolderGetRequest_builder{Ref: holderRef(holder)}.Build())
	require.NoError(t, err)
	tenant, err := pdid.From(h.GetTenant().GetId())
	require.NoError(t, err)
	token, sum, err := keys.Mint(keys.PrefixTenant)
	require.NoError(t, err)
	_, err = r.Server.Ungated.ApiKey().Add(ctx, rstr.ApiKeyAddRequest_builder{
		Holder:  holderRef(holder),
		App:     rstr.HolderRef_builder{Slug: rstr.HolderRefBySlug_builder{Alias: z.Ptr(App), Tenant: tenantRef(tenant)}.Build()}.Build(),
		Alias:   fmt.Sprintf("minted-%x", sum[:6]),
		Secret:  sum,
		Methods: methods,
		SignIn:  z.Ptr(signIn),
	}.Build())
	require.NoError(t, err)

	return token
}

// SignOutEverywhere voids everything issued to somebody until now, by the
// operator (`Holder.Invalidate`).
func (r *Roster) SignOutEverywhere(ctx context.Context, holder pdid.Id) error {
	_, err := rstr.NewHolderServiceClient(r.conn).Invalidate(r.asOperator(ctx), rstr.HolderInvalidateRequest_builder{Ref: holderRef(holder)}.Build())
	return err
}

// Suspend stops somebody signing in, and what they held working, by the
// operator (`Holder.Disable`).
func (r *Roster) Suspend(ctx context.Context, holder pdid.Id) error {
	_, err := rstr.NewHolderServiceClient(r.conn).Disable(r.asOperator(ctx), rstr.HolderDisableRequest_builder{Ref: holderRef(holder)}.Build())
	return err
}

// Erase erases somebody, by the operator: roster has them no more.
func (r *Roster) Erase(ctx context.Context, holder pdid.Id) error {
	_, err := rstr.NewHolderServiceClient(r.conn).Erase(r.asOperator(ctx), holderRef(holder))
	return err
}

// Accessed is how many rows roster's access record holds, once what waits
// to be written is: one for every read whose answer carried somebody's
// data.
func (r *Roster) Accessed(ctx context.Context) (int, error) {
	if err := r.Server.Access.Flush(ctx); err != nil {
		return 0, err
	}

	return r.Server.Ent.Access.Query().Count(ctx)
}

// IssueKey mints somebody of a tenant a key, as they do it themselves at
// roster's account page: roster's `ApiKeyService/Issue` asked as them, so
// what it may call is held to what they hold there -- for the app `app` by
// its alias in the tenant, Shale's is [App], or for roster itself where it
// is empty, ending at `ends` unless that is zero. Answers the token, shown
// this once, and the key's identifier.
func (r *Roster) IssueKey(ctx context.Context, tenant, alias, name, app string, methods []string, ends time.Time) (string, pdid.Id, error) {
	return r.issue(ctx, tenant, alias, name, app, methods, "", ends)
}

// IssueScopedKey is [Roster.IssueKey] for Shale with a scope, which roster
// keeps as it is given and Shale reads (a list of cameras, §33.1).
func (r *Roster) IssueScopedKey(ctx context.Context, tenant, alias, name string, methods []string, scope string) (string, pdid.Id, error) {
	return r.issue(ctx, tenant, alias, name, App, methods, scope, time.Time{})
}

func (r *Roster) issue(ctx context.Context, tenant, alias, name, app string, methods []string, scope string, ends time.Time) (string, pdid.Id, error) {
	tref := rstr.TenantRef_builder{Alias: z.Ptr(tenant)}.Build()
	req := rstr.ApiKeyIssueRequest_builder{
		Holder:  rstr.HolderRef_builder{Slug: rstr.HolderRefBySlug_builder{Alias: z.Ptr(alias), Tenant: tref}.Build()}.Build(),
		Alias:   name,
		Methods: methods,
		Scope:   scope,
	}
	if app != "" {
		req.App = rstr.HolderRef_builder{Slug: rstr.HolderRefBySlug_builder{Alias: z.Ptr(app), Tenant: tref}.Build()}.Build()
	}
	if !ends.IsZero() {
		req.DateExpired = timestamppb.New(ends)
	}
	as, err := r.asPerson(ctx, tenant, alias, append([]string{rstr.ApiKeyService_Issue_FullMethodName}, methods...))
	if err != nil {
		return "", pdid.Nil, err
	}
	v, err := rstr.NewApiKeyServiceClient(r.conn).Issue(as, req.Build())
	if err != nil {
		return "", pdid.Nil, fmt.Errorf("roster: issue: %w", err)
	}

	return v.GetToken(), pdid.Id(v.GetKey().GetId()), nil
}

// EndKey ends a key as its person does at roster's account page:
// `ApiKeyService/Erase`, asked as them.
func (r *Roster) EndKey(ctx context.Context, tenant, alias string, key pdid.Id) error {
	as, err := r.asPerson(ctx, tenant, alias, []string{rstr.ApiKeyService_Erase_FullMethodName})
	if err != nil {
		return err
	}
	_, err = rstr.NewApiKeyServiceClient(r.conn).Erase(as, rstr.ApiKeyRef_builder{Id: key.Bytes()}.Build())

	return err
}

// asPerson is a call as somebody of a tenant, over the wire: a key of
// theirs minted at the box naming the methods the call needs and hands on,
// since roster holds what a credential hands on to what it may call. What
// they may do is still their bindings' to say.
func (r *Roster) asPerson(ctx context.Context, tenant, alias string, methods []string) (context.Context, error) {
	h, err := r.holder(ctx, tenant, alias)
	if err != nil {
		return nil, err
	}
	v, err := r.Server.Ungated.ApiKey().Issue(ctx, rstr.ApiKeyIssueRequest_builder{
		Holder:  holderRef(h),
		Alias:   fmt.Sprintf("as-%d", r.exchanges.Add(1)),
		Methods: methods,
	}.Build())
	if err != nil {
		return nil, err
	}

	return auth.BearerProvider(v.GetToken()).Provide(ctx), nil
}

// InstallApp installs another app in a tenant, as `roster app install
// --serves … --administer …` does, with nothing of roster's allowed it but
// reading a person: what a key for another app is minted for.
func (r *Roster) InstallApp(ctx context.Context, tenant, app string, serves, administer []string) error {
	_, err := rostercli.InstallApp(ctx, r.Server, rostercli.AppInstall{
		Name: app, Tenant: tenant, Allow: []string{"/roster.HolderService/Get"}, Serves: serves, Administer: administer,
	})

	return err
}

func holderRef(id pdid.Id) *rstr.HolderRef { return rstr.HolderRef_builder{Id: id.Bytes()}.Build() }
func tenantRef(id pdid.Id) *rstr.TenantRef { return rstr.TenantRef_builder{Id: id.Bytes()}.Build() }
