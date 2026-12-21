package identity

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lesomnus/shale/internal/testroster"
)

// atRoster is a roster of its own on loopback (internal/testroster) and the
// store over it, with the deployment key it nominated in every tenant.
func atRoster(t *testing.T) (*Store, *testroster.Roster) {
	t.Helper()
	r := testroster.New(t)
	s, err := Open(Config{Addr: r.Addr, Insecure: true, Key: r.Key}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { s.Close() })

	return s, r
}

// Shale's store over roster (§33.1): a person signs in with the password
// roster holds, a wrong one is refused and says nothing else, a person made
// later through Shale has no password until roster gives them one, and
// every call goes as the holder the tenant nominated for the deployment
// key.
func TestRoster(t *testing.T) {
	ctx := context.Background()
	s, r := atRoster(t)

	const opPass, adminPass = "the operator's password", "the admin's password"
	require.NoError(t, r.SetPassword(ctx, "cluster", "ops", opPass))
	require.NoError(t, r.SetPassword(ctx, "acme", "admin", adminPass))
	ops, err := r.Lookup(ctx, "cluster", "ops")
	require.NoError(t, err)
	admin, err := r.Lookup(ctx, "acme", "admin")
	require.NoError(t, err)
	require.NotEqual(t, ops.Tenant, admin.Tenant)

	p, err := s.Verify(ctx, "acme", "admin", adminPass)
	require.NoError(t, err)
	require.Equal(t, admin.Id, p.Id)
	require.Equal(t, admin.Tenant, p.Tenant)
	require.Equal(t, "admin", p.Alias)
	require.Equal(t, "acme", p.TenantAlias)

	_, err = s.Verify(ctx, "acme", "admin", "wrong")
	require.ErrorIs(t, err, ErrRefused)
	_, err = s.Verify(ctx, "acme", "nobody", adminPass)
	require.ErrorIs(t, err, ErrRefused)
	_, err = s.Verify(ctx, "nowhere", "admin", adminPass)
	require.ErrorIs(t, err, ErrNoTenant)
	// The operators' password opens nothing in the other tenant.
	_, err = s.Verify(ctx, "acme", "ops", opPass)
	require.ErrorIs(t, err, ErrRefused)

	// Looked up by name, with nothing to check.
	q, err := s.Lookup(ctx, "acme", "admin")
	require.NoError(t, err)
	require.Equal(t, admin.Id, q.Id)
	_, err = s.Lookup(ctx, "acme", "nobody")
	require.ErrorIs(t, err, ErrNoPerson)

	id, name, err := s.Tenant(ctx, "acme")
	require.NoError(t, err)
	require.Equal(t, admin.Tenant, id)
	require.Equal(t, "ACME", name)
	_, _, err = s.Tenant(ctx, "nowhere")
	require.ErrorIs(t, err, ErrNoTenant)

	// A person made later, through Shale, with no password until roster
	// gives them one.
	bob, err := s.AddPerson(ctx, "acme", "bob", "Bob")
	require.NoError(t, err)
	require.Equal(t, admin.Tenant, bob.Tenant)
	_, err = s.Verify(ctx, "acme", "bob", "anything")
	require.ErrorIs(t, err, ErrRefused, "no password yet")
	require.NoError(t, r.SetPassword(ctx, "acme", "bob", "correct horse battery"))
	p, err = s.Verify(ctx, "acme", "bob", "correct horse battery")
	require.NoError(t, err)
	require.Equal(t, bob.Id, p.Id)

	// Enough wrong answers close the account for a while.
	var locked bool
	for range 12 {
		_, err = s.Verify(ctx, "acme", "bob", "wrong")
		var l Locked
		if errors.As(err, &l) {
			require.True(t, l.Until.After(time.Now()))
			locked = true
			break
		}
	}
	require.True(t, locked, "a lockout after repeated wrong answers")

	vs, err := s.Tenants(ctx)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"acme", "cluster"}, vs)
}

// A configuration that names no roster is refused at once, saying that
// Shale runs none of its own; one that names no key, likewise.
func TestOpenNeedsRoster(t *testing.T) {
	_, err := Open(Config{}, nil)
	require.ErrorIs(t, err, ErrNoRoster)
	require.Contains(t, err.Error(), "auth.roster.addr")
	_, err = Open(Config{Addr: "127.0.0.1:1", Insecure: true}, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "auth.roster.key")
}
