package e2e_test

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/cmd"
	"github.com/lesomnus/shale/internal/identity"
)

// A person makes, sees and ends their keys for Shale (§33.1). The key is
// made at roster: BeginKey begins it at roster's account app, which this
// deployment does not name, so it says so after Shale's own rules, and the
// key is minted as the account page mints it once the person says yes
// there, held to roster's rules. It is taken at the door with the methods
// it names; it is listed for its person with its name, methods, end, when
// it was made and used, and for nobody else; it is ended by its person and
// by nobody else, and refused within the remembering after that. A key of
// roster's own and a key for another app are not among a person's keys for
// Shale. A key that names ListKeys and EndKey lists and ends. A person with
// no role of Shale's lists their keys, and is refused one by roster's rule.
// The cluster API serves none of it.
func TestPersonsOwnKeys(t *testing.T) {
	c := start(t, func(c *cmd.Config) {
		c.Auth.Operators = identity.OperatorsConfig{Tenant: "acme", Ttl: standingTtl, Reads: "granted"}
	})
	ctx := context.Background()
	id := c.roster
	conn := plainConn(t, c.running.TenantAddr)
	holders := api.NewHolderServiceClient(conn)
	tenantBase, _ := httpBases(t, c)
	session := func(alias string) context.Context {
		t.Helper()
		require.NoError(t, id.SetPassword(ctx, "acme", alias, alias+"'s password"))
		code, cookie := signIn(t, tenantBase, "acme", alias, alias+"'s password")
		require.Equal(t, http.StatusNoContent, code)
		return metadata.AppendToOutgoingContext(ctx, "cookie", "shale_tenant="+cookie)
	}
	bearer := func(token string) context.Context {
		return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
	}
	listSets := func(ctx context.Context) error {
		_, err := api.NewSetServiceClient(conn).List(ctx, api.SetListRequest_builder{}.Build())
		return err
	}
	own := []string{
		api.HolderService_BeginKey_FullMethodName, api.HolderService_PollKey_FullMethodName,
		api.HolderService_ListKeys_FullMethodName, api.HolderService_EndKey_FullMethodName,
	}
	reads := []string{api.SetService_List_FullMethodName, api.SetService_Get_FullMethodName}

	bob, err := id.AddPerson(ctx, "acme", "bob", "Bob")
	require.NoError(t, err)
	_, err = id.Grant(ctx, "acme", "reader", append(append([]string{}, reads...), own...), bob.Id)
	require.NoError(t, err)
	asBob := session("bob")

	// Begun at the account app, which is not named here; made at roster as
	// its account page makes it once Bob says yes there.
	ends := time.Now().Add(90 * 24 * time.Hour).Truncate(time.Second)
	_, err = holders.BeginKey(asBob, api.HolderBeginKeyRequest_builder{
		Name: "script", Methods: reads[:1], DateExpired: timestamppb.New(ends),
	}.Build())
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
	require.Contains(t, status.Convert(err).Message(), "auth.roster.account")
	token, made, err := id.IssueKey(ctx, "acme", "bob", "script", identity.Agent, reads[:1], ends)
	require.NoError(t, err)
	require.NotEmpty(t, token)

	// Taken at the door with the methods it names, and no other.
	require.NoError(t, listSets(bearer(token)))
	_, err = api.NewSourceServiceClient(conn).List(bearer(token), api.SourceListRequest_builder{}.Build())
	require.Equal(t, codes.PermissionDenied, status.Code(err), "a method the key does not name: %v", err)

	// Listed for Bob, with what roster holds of it, and nothing that is
	// not his for Shale: a key of roster's own, one for another app.
	_, err = id.Grant(ctx, "acme", "me", []string{"/roster.MeService/Get"}, bob.Id)
	require.NoError(t, err)
	_, _, err = id.IssueKey(ctx, "acme", "bob", "rosters", "", []string{"/roster.MeService/Get"}, time.Time{})
	require.NoError(t, err)
	require.NoError(t, id.InstallApp(ctx, "acme", "loft", []string{"/loft.*/*"}, []string{"bob"}))
	_, _, err = id.IssueKey(ctx, "acme", "bob", "lofts", "loft", []string{"/loft.AssetService/Get"}, time.Time{})
	require.NoError(t, err)
	listed, err := holders.ListKeys(asBob, api.HolderListKeysRequest_builder{}.Build())
	require.NoError(t, err)
	require.Len(t, listed.GetKeys(), 1, "%v", listed.GetKeys())
	k := listed.GetKeys()[0]
	require.Equal(t, made.Bytes(), k.GetId())
	require.Equal(t, "script", k.GetName())
	require.Equal(t, reads[:1], k.GetMethods())
	require.True(t, k.GetDateExpired().AsTime().Equal(ends))
	require.NotNil(t, k.GetDateCreated())
	require.NotNil(t, k.GetDateUsed(), "used at the door above")
	require.ElementsMatch(t, append(append([]string{}, reads...), own...), listed.GetHolds(), "what a key of his may be given")
	require.ElementsMatch(t, reads, listed.GetReads(), "the console's reads he holds")
	require.Equal(t, standingTtl, listed.GetRemembered().AsDuration())

	// Shale's rules, before anybody is asked to say yes: a name not spelled
	// as a name is, an end that has passed.
	_, err = holders.BeginKey(asBob, api.HolderBeginKeyRequest_builder{Name: "My Script", Methods: reads[:1]}.Build())
	require.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
	_, err = holders.BeginKey(asBob, api.HolderBeginKeyRequest_builder{Name: "late", Methods: reads[:1], DateExpired: timestamppb.New(time.Now().Add(-time.Minute))}.Build())
	require.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
	// roster's, in roster's words, where it mints: a method Bob does not
	// hold, a name he has used.
	_, _, err = id.IssueKey(ctx, "acme", "bob", "wider", identity.Agent, []string{api.SetService_Add_FullMethodName}, time.Time{})
	require.Equal(t, codes.PermissionDenied, status.Code(err), "%v", err)
	require.Contains(t, status.Convert(err).Message(), "you do not hold")
	_, _, err = id.IssueKey(ctx, "acme", "bob", "script", identity.Agent, reads[:1], time.Time{})
	require.Equal(t, codes.AlreadyExists, status.Code(err), "%v", err)

	// A key that names ListKeys lists, as its person does.
	keyed, _, err := id.IssueKey(ctx, "acme", "bob", "keys", identity.Agent, own, time.Time{})
	require.NoError(t, err)
	byKey, err := holders.ListKeys(bearer(keyed), api.HolderListKeysRequest_builder{}.Build())
	require.NoError(t, err)
	require.Len(t, byKey.GetKeys(), 2)
	_, err = holders.ListKeys(bearer(token), api.HolderListKeysRequest_builder{}.Build())
	require.Equal(t, codes.PermissionDenied, status.Code(err), "a key that does not name ListKeys")

	// Carol, who holds no role of Shale's at all: her own list, empty and
	// not refused even with reads granted, and no key, by roster's rule.
	// Bob's key is not hers to see or end.
	_, err = id.AddPerson(ctx, "acme", "carol", "Carol")
	require.NoError(t, err)
	asCarol := session("carol")
	theirs, err := holders.ListKeys(asCarol, api.HolderListKeysRequest_builder{}.Build())
	require.NoError(t, err)
	require.Empty(t, theirs.GetKeys())
	require.Empty(t, theirs.GetHolds(), "she can be given no key")
	_, _, err = id.IssueKey(ctx, "acme", "carol", "mine", identity.Agent, reads[:1], time.Time{})
	require.Equal(t, codes.PermissionDenied, status.Code(err), "%v", err)
	_, err = holders.EndKey(asCarol, api.HolderEndKeyRequest_builder{Id: k.GetId()}.Build())
	require.Equal(t, codes.NotFound, status.Code(err), "somebody else's key: %v", err)
	require.NoError(t, listSets(bearer(token)), "and it goes on")

	// The cluster API serves none of it, an operator's session included.
	_, err = api.NewHolderServiceClient(c.dialCluster("@acme/admin")).ListKeys(ctx, api.HolderListKeysRequest_builder{}.Build())
	require.Equal(t, codes.PermissionDenied, status.Code(err), "%v", err)

	// Ended by Bob: the answer says how long it is remembered, and it is
	// refused within that.
	ended, err := holders.EndKey(asBob, api.HolderEndKeyRequest_builder{Id: k.GetId()}.Build())
	require.NoError(t, err)
	require.Equal(t, standingTtl, ended.GetRemembered().AsDuration())
	began := time.Now()
	require.Eventually(t, func() bool { return status.Code(listSets(bearer(token))) == codes.Unauthenticated }, standingTtl+standingSlack, 50*time.Millisecond)
	require.Less(t, time.Since(began), standingTtl+standingSlack)
	after, err := holders.ListKeys(asBob, api.HolderListKeysRequest_builder{}.Build())
	require.NoError(t, err)
	require.Len(t, after.GetKeys(), 1, "the key that lists, and not the one ended")
	_, err = holders.EndKey(asBob, api.HolderEndKeyRequest_builder{Id: k.GetId()}.Build())
	require.Equal(t, codes.NotFound, status.Code(err), "ended already")
}
