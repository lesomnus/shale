package core

import (
	"context"
	stdsql "database/sql"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lesomnus/payday/config"
	"github.com/ncruces/go-sqlite3"
	"github.com/protobuf-orm/ent/dialect/sql"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/ent"
	"github.com/lesomnus/shale/server/bare"
	"github.com/lesomnus/shale/server/pd"
)

// over is the fixture's core over another connection of its database.
func (f *acceptFixture) over(dialect string, db *stdsql.DB) Core {
	f.t.Helper()
	driver := sql.OpenDB(dialect, db)
	client := ent.NewClient(ent.Driver(driver))
	own, err := pd.NewSink(client, bare.WithMinter(pd.Minter()))
	require.NoError(f.t, err)

	return New(own, &Deps{Ent: client, Own: own, Drv: driver, Now: f.core.d.Now, Log: f.core.d.Log})
}

// A control plane whose disk is full takes no event, and says so: the node
// keeps the batch and sends it again. Before, SQLite's disk-full counted as
// the event's own fault, so the event was answered for and lost (#411).
func TestEventOnAFullDisk(t *testing.T) {
	dsn := "file:" + filepath.Join(t.TempDir(), "shale.db") + "?_pragma=foreign_keys(1)"
	f := newAcceptFixtureOn(t, config.DbConfig{Driver: "sqlite3", Dsn: dsn})
	id, at := f.lamina(time.Hour)
	// The database may not grow, which is what a full disk is to it; and the
	// event does not fit in what it has.
	key := strings.Repeat("k", 1<<20)
	full, dialect, err := config.DbConfig{Driver: "sqlite3", Dsn: dsn + "&_pragma=max_page_count(1)"}.Open(t.Context())
	require.NoError(t, err)
	defer full.Close()
	roomy := f.core
	f.core = f.over(dialect, full)

	err = f.core.ownTx(t.Context(), func(ctx context.Context, own api.Server) error {
		return f.core.applyStored(ctx, own, f.node, f.stored(id, at, key, 1, false).GetStored())
	})
	require.ErrorIs(t, err, sqlite3.FULL)
	_, err = f.push(f.stored(id, at, key, 1, false))
	require.Equal(t, codes.Unavailable, status.Code(err), "%v", err)

	f.core = roomy
	f.applies(f.stored(id, at, key, 1, false))
	require.Equal(t, api.LaminaState_LAMINA_STATE_COMMITTED, f.get(id).GetState())
}
