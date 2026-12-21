package cmd

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lesomnus/shale/internal/identity"
	"github.com/lesomnus/shale/internal/sso"
)

// `auth.oidc.untyped_access_token` tells an access token from an ID token by
// its audience alone, so Shale's API may be called nothing a client Shale
// knows of is called: the console's, the CLI's, or an app's (§33.1).
func TestCheckUntyped(t *testing.T) {
	base := func() AuthConfig {
		return AuthConfig{
			Oidc:       sso.Config{Issuer: "https://issuer.example", ClientId: "shale", CliClientId: "shale-cli", Audience: "urn:test:api:shale", UntypedAccessToken: true},
			Operators:  identity.OperatorsConfig{Tenant: "acme"},
			Delegation: DelegationConfig{Audience: "urn:test:api:shale", Clients: map[string]string{"portal-client": "portal"}},
		}
	}
	require.NoError(t, base().checkUntyped())

	for name, bend := range map[string]func(*AuthConfig){
		"the console's": func(a *AuthConfig) { a.Oidc.Audience = "shale" },
		"the CLI's":     func(a *AuthConfig) { a.Oidc.Audience = "shale-cli" },
		"the CLI's, by its old name": func(a *AuthConfig) {
			a.Oidc.CliClientId, a.Oidc.DeviceClientId, a.Oidc.Audience = "", "shale-device", "shale-device"
		},
		"an app's":                       func(a *AuthConfig) { a.Oidc.Audience = "portal-client" },
		"an app's, as the delegations'":  func(a *AuthConfig) { a.Delegation.Audience = "portal-client" },
		"the console's, by the fallback": func(a *AuthConfig) { a.Oidc.Audience, a.Delegation.Audience = "", "shale" },
	} {
		a := base()
		bend(&a)
		require.ErrorContains(t, a.checkUntyped(), "auth.oidc.untyped_access_token", name)

		a.Oidc.UntypedAccessToken = false
		require.NoError(t, a.checkUntyped(), "%s, with the setting off", name)
	}
}
