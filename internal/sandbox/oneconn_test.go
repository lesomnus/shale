package sandbox_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lesomnus/payday/auth"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/cli"
	"github.com/lesomnus/shale/cmd"
	"github.com/lesomnus/shale/internal/sandbox"
)

// A producer negotiates and records on a database with one connection: a
// read inside a transaction goes through the transaction, the wall's own
// question of which sites the caller sees among them. The page's SQLite
// (memdb) refuses a read beside a writer, so there the producer never
// negotiated and the sandbox recorded nothing; here the same read waits for
// the connection its own transaction holds, and nothing records either.
func TestRecordsOnOneConnection(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c := &cmd.Config{}
	cli.ApplyDev(c, t.TempDir())
	c.Auth.Roster.None = true
	c.Control.AutoAdopt = false
	s, err := cmd.Build(ctx, *c)
	require.NoError(t, err)
	defer s.Close()
	require.NoError(t, cli.Migrate(ctx, s))
	s.Db.SetMaxOpenConns(1)

	b := sandbox.New(s)
	b.Every = 300 * time.Millisecond
	b.Segment = 900 * time.Millisecond
	require.NoError(t, b.Seed(ctx))
	done := make(chan error, 1)
	go func() { done <- b.Run(ctx) }()

	admin, err := sandbox.As(ctx, s, auth.Identity{Tenant: "acme", Alias: "admin"}, api.LaminaService_List_FullMethodName)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		vs, err := s.Walled.Lamina().List(admin, api.LaminaListRequest_builder{Size: 100}.Build())
		if err != nil {
			return false
		}
		for _, v := range vs.GetItems() {
			if v.GetState() == api.LaminaState_LAMINA_STATE_COMMITTED {
				return true
			}
		}

		return false
	}, 20*time.Second, 200*time.Millisecond, "a segment is stored")

	cancel()
	<-done
}
