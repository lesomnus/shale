package cmd

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/lesomnus/payday/config"
	"github.com/protobuf-orm/ent/dialect"
	entsql "github.com/protobuf-orm/ent/dialect/sql"
	"github.com/stretchr/testify/require"
)

func turnsFixture(t *testing.T, patience time.Duration) *turns {
	db, dia, err := config.DbConfig{Driver: "sqlite3", Dsn: "file:" + filepath.Join(t.TempDir(), "t.db") + "?_pragma=busy_timeout(5000)"}.Open(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	d := inTurns(entsql.OpenDB(dia, db)).(*turns)
	d.patience = patience
	require.NoError(t, d.Exec(t.Context(), "CREATE TABLE t (n INTEGER)", []any{}, nil))

	return d
}

func (d *turns) put(ctx context.Context, n int, held func()) error {
	tx, err := d.Tx(ctx)
	if err != nil {
		return err
	}
	if err := tx.Exec(ctx, "INSERT INTO t VALUES (?)", []any{n}, nil); err != nil {
		tx.Rollback()
		return err
	}
	if held != nil {
		held()
	}

	return tx.Commit()
}

// Two writers that write as fast as they can do not keep a third from the
// database: it is served after those that came before it, however slow each
// write is. Without turns it slept while they took the lock from each other,
// and at times until busy_timeout.
func TestWritersTakeTurns(t *testing.T) {
	d := turnsFixture(t, time.Minute)
	ctx, stop := context.WithCancel(t.Context())
	var hot sync.WaitGroup
	for range 3 {
		hot.Go(func() {
			for ctx.Err() == nil {
				if err := d.put(context.Background(), 0, func() { time.Sleep(20 * time.Millisecond) }); err != nil {
					t.Error(err)
				}
			}
		})
	}
	defer hot.Wait()
	defer stop()
	for k := range 10 {
		began := time.Now()
		var before, after int64
		count := func() (n int64) {
			var rows entsql.Rows
			require.NoError(t, d.Query(t.Context(), "SELECT COUNT(*) FROM t WHERE n = 0", []any{}, &rows))
			defer rows.Close()
			require.True(t, rows.Next())
			require.NoError(t, rows.Scan(&n))
			return n
		}
		before = count()
		require.NoError(t, d.put(t.Context(), k+1, nil))
		after = count()
		require.LessOrEqual(t, after-before, int64(8), "write %d waited for %s", k, time.Since(began))
	}
}

// A turn comes back with the transaction's end, whichever it is, and with its
// context's; one that is not given back holds the others up for a while and
// not for good.
func TestTurnsComeBack(t *testing.T) {
	d := turnsFixture(t, time.Minute)
	for name, end := range map[string]func(tx dialect.Tx, cancel func()){
		"commit":   func(tx dialect.Tx, _ func()) { require.NoError(t, tx.Commit()) },
		"rollback": func(tx dialect.Tx, _ func()) { require.NoError(t, tx.Rollback()) },
		"canceled": func(_ dialect.Tx, cancel func()) { cancel() },
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			tx, err := d.Tx(ctx)
			require.NoError(t, err)
			waiting, giveUp := context.WithTimeout(t.Context(), 20*time.Millisecond)
			defer giveUp()
			_, err = d.Tx(waiting)
			require.ErrorIs(t, err, context.DeadlineExceeded, "it is held")
			end(tx, cancel)
			require.NoError(t, d.put(t.Context(), 1, nil))
		})
	}

	d.patience = 10 * time.Millisecond
	give, err := d.take(t.Context())
	require.NoError(t, err)
	defer give()
	require.NoError(t, d.put(t.Context(), 1, nil), "it goes without")
}
