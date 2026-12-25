package cmd

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/protobuf-orm/ent/dialect"
	entsql "github.com/protobuf-orm/ent/dialect/sql"
)

// turnPatience is how long a write waits for its turn before it goes to the
// database without one. What holds a turn that long is stuck, or waits for
// this very write, and the database's own busy timeout has the last word.
const turnPatience = 10 * time.Second

// turns has the writes of this process go to SQLite in the order they came.
//
// SQLite takes one writer at a time and has no queue: whoever finds the
// database locked sleeps and looks again, for `busy_timeout` in all, and
// whoever comes along as it is let go has it. Under two or three steady
// writers the others can miss every time. On a machine that was slow enough,
// heartbeats and applied camera configurations failed with "database is
// locked", one after another, while uploads were being allocated.
type turns struct {
	*entsql.Driver
	// turn holds one token, which the writer has. Those that wait to send are
	// served in the order they began to.
	turn     chan struct{}
	patience time.Duration
}

// inTurns is the driver of a control plane's database: one whose writes take
// turns on SQLite, and the driver as it is elsewhere.
func inTurns(drv *entsql.Driver) dialect.Driver {
	if drv.Dialect() != dialect.SQLite {
		return drv
	}

	return &turns{Driver: drv, turn: make(chan struct{}, 1), patience: turnPatience}
}

// take waits for a turn and answers what gives it back, which also happens as
// ctx ends: the transaction is rolled back then.
func (d *turns) take(ctx context.Context) (func(), error) {
	select {
	case d.turn <- struct{}{}:
	default:
		late := time.NewTimer(d.patience)
		defer late.Stop()
		select {
		case d.turn <- struct{}{}:
		case <-late.C:
			return func() {}, nil
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		}
	}
	var once sync.Once
	give := func() { once.Do(func() { <-d.turn }) }
	stop := context.AfterFunc(ctx, give)

	return func() { stop(); give() }, nil
}

func (d *turns) Tx(ctx context.Context) (dialect.Tx, error) { return d.BeginTx(ctx, nil) }

func (d *turns) BeginTx(ctx context.Context, opts *entsql.TxOptions) (dialect.Tx, error) {
	if opts != nil && opts.ReadOnly {
		return d.Driver.BeginTx(ctx, opts)
	}
	give, err := d.take(ctx)
	if err != nil {
		return nil, err
	}
	tx, err := d.Driver.BeginTx(ctx, opts)
	if err != nil {
		give()
		return nil, err
	}

	return &turnTx{Tx: tx, give: give}, nil
}

func (d *turns) Exec(ctx context.Context, query string, args, v any) error {
	give, err := d.take(ctx)
	if err != nil {
		return err
	}
	defer give()

	return d.Driver.Exec(ctx, query, args, v)
}

func (d *turns) Query(ctx context.Context, query string, args, v any) error {
	if !writes(query) {
		return d.Driver.Query(ctx, query, args, v)
	}
	give, err := d.take(ctx)
	if err != nil {
		return err
	}
	defer give()

	return d.Driver.Query(ctx, query, args, v)
}

// writes says whether a statement that answers rows is a write (RETURNING).
func writes(query string) bool {
	verb, _, _ := strings.Cut(strings.TrimSpace(query), " ")
	switch strings.ToUpper(verb) {
	case "INSERT", "UPDATE", "DELETE", "REPLACE":
		return true
	}

	return false
}

type turnTx struct {
	dialect.Tx
	give func()
}

func (t *turnTx) Commit() error {
	defer t.give()

	return t.Tx.Commit()
}

func (t *turnTx) Rollback() error {
	defer t.give()

	return t.Tx.Rollback()
}
