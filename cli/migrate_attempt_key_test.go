package cli

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lesomnus/shale/cmd"
	"github.com/lesomnus/shale/internal/ent"
	entmigrate "github.com/lesomnus/shale/internal/ent/migrate"
)

// requireMigrateAddsAttemptKey is a database from before an attempt kept its
// key (§12.1), with an attempt in it: the column is added and the row says it
// has none, which is how the control plane knows to work it out. A process
// of the build before, beside this one while an upgrade rolls, writes a row
// that says the same.
func requireMigrateAddsAttemptKey(t *testing.T, ctx context.Context, s *cmd.Server, c dbCatalog) {
	require.NoError(t, Migrate(ctx, s))
	_, err := s.Db.ExecContext(ctx, `ALTER TABLE attempt DROP COLUMN lamina_key`)
	require.NoError(t, err)
	made := map[string]string{}
	old := insertRow(t, ctx, s, c, entmigrate.AttemptTable, made)

	require.NoError(t, Migrate(ctx, s))
	delete(made, "attempt")
	beside := insertRow(t, ctx, s, c, entmigrate.AttemptTable, made)
	require.NotEqual(t, old, beside)
	rows, err := ent.NewClient(ent.Driver(s.Drv)).Attempt.Query().All(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	for _, v := range rows {
		require.True(t, strings.EqualFold(v.Id.String(), old) || strings.EqualFold(v.Id.String(), beside))
		require.Empty(t, v.LaminaKey)
	}
	require.NoError(t, Migrate(ctx, s), "and changes nothing the second time")
}

func TestMigrateAddsAttemptKey(t *testing.T) {
	ctx := context.Background()
	requireMigrateAddsAttemptKey(t, ctx, sqliteServer(t, ctx), sqliteDb)
}

// Run with SHALE_E2E_DB_DSN; the database is emptied first.
func TestMigrateAddsAttemptKeyOnPostgreSQL(t *testing.T) {
	dsn := os.Getenv("SHALE_E2E_DB_DSN")
	if dsn == "" {
		t.Skip("SHALE_E2E_DB_DSN names no PostgreSQL database")
	}
	ctx := context.Background()
	s := pgServer(t, ctx, dsn)
	_, err := s.Db.ExecContext(ctx, "drop schema public cascade; create schema public")
	require.NoError(t, err)
	requireMigrateAddsAttemptKey(t, ctx, s, pgDb)
}
