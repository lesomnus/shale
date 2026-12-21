package testroster_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lesomnus/shale/internal/testroster"
)

// The deployment a test starts with, and each act on it.
func TestRoster(t *testing.T) {
	ctx := context.Background()
	r := testroster.New(t, "globex")
	require.NotEmpty(t, r.Addr)
	require.NotEmpty(t, r.Key)

	for tenant, admin := range testroster.Tenants {
		p, err := r.Lookup(ctx, tenant, admin)
		require.NoError(t, err, tenant)
		require.Equal(t, r.Tenant(tenant), p.Tenant)
		require.Equal(t, tenant, p.TenantAlias)
	}
	_, err := r.Lookup(ctx, "cluster", "ops")
	require.NoError(t, err)

	bob, err := r.AddPerson(ctx, "acme", "bob", "Bob")
	require.NoError(t, err)
	got, err := r.Lookup(ctx, "acme", "bob")
	require.NoError(t, err)
	require.Equal(t, bob.Id, got.Id)
	require.NoError(t, r.SetPassword(ctx, "acme", "bob", "pw-bob-1234"))

	binding, err := r.Grant(ctx, "acme", testroster.OperatorRole, []string{testroster.Everything}, bob.Id)
	require.NoError(t, err)
	require.NoError(t, r.Ungrant(ctx, binding))
	_, err = r.Grant(ctx, "acme", "mixed", []string{testroster.Everything, "/roster.MeService/Get"}, bob.Id)
	require.Error(t, err)

	boss, pw, err := r.Seed(ctx, "globex", "boss")
	require.NoError(t, err)
	require.NotEmpty(t, pw)
	require.Equal(t, r.Tenant("globex"), boss.Tenant)

	// A key is held to what its person holds: nothing of Shale's yet, then
	// what a role of Shale's bound to them names.
	_, _, err = r.IssueKey(ctx, "acme", "bob", "reads", testroster.App, []string{"/shale.SetService/List"}, time.Time{})
	require.Error(t, err)
	_, err = r.Grant(ctx, "acme", "reader", []string{"/shale.SetService/List"}, bob.Id)
	require.NoError(t, err)
	_, _, err = r.IssueKey(ctx, "acme", "bob", "reads", testroster.App, []string{"/shale.SetService/List"}, time.Time{})
	require.NoError(t, err)
	_, _, err = r.IssueScopedKey(ctx, "acme", "bob", "scoped", []string{"/shale.SetService/List"}, "a-list")
	require.NoError(t, err)
	_, keyId, err := r.IssueKey(ctx, "acme", "admin", "own", "", []string{"/roster.MeService/Get"}, time.Time{})
	require.NoError(t, err)
	require.NoError(t, r.EndKey(ctx, "acme", "admin", keyId))

	portal, err := r.AddPerson(ctx, "acme", "portal", "Portal")
	require.NoError(t, err)
	_, err = r.Grant(ctx, "acme", "app", []string{"/roster.DelegationService/Exchange"}, portal.Id)
	require.NoError(t, err)
	tok, err := r.Exchange(ctx, "acme", "portal", []string{"/shale.DelegationService/*"})
	require.NoError(t, err)
	require.NotEmpty(t, tok)

	require.NoError(t, r.InstallApp(ctx, "acme", "loft", []string{"/loft.*/*"}, []string{"admin"}))
	require.NoError(t, r.SignOutEverywhere(ctx, bob.Id))
	require.NoError(t, r.Suspend(ctx, bob.Id))
	require.NoError(t, r.Erase(ctx, bob.Id))
	_, err = r.Accessed(ctx)
	require.NoError(t, err)
}
