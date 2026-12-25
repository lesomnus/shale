package core

import (
	"bytes"
	"context"
	"slices"
	"uuid"

	"github.com/protobuf-orm/ent/dialect"
	"github.com/protobuf-orm/ent/dialect/sql"

	"github.com/lesomnus/shale/internal/ent"
	"github.com/lesomnus/shale/internal/ent/lamina"
	entset "github.com/lesomnus/shale/internal/ent/set"
	"github.com/lesomnus/shale/internal/ent/sink"
	"github.com/lesomnus/shale/internal/ent/source"
)

// The rows of the write path are held in the order camera.go states: the
// sets', the sources', the laminae's, their attempts', the tenants'. What
// decides on a lamina or on one of its attempts holds the lamina first and
// reads both once it does, so what it decided on is what it writes over.
//
// The isolation this relies on: PostgreSQL at READ COMMITTED, which is what
// a transaction here begins at. A statement sees what was committed when it
// began, and one that waited for a row's lock answers the row as whoever
// held it left it; so a row is read after its lock is taken, or by the
// statement that takes it, and never before. On SQLite a transaction takes
// the one write lock at its BEGIN (BEGIN IMMEDIATE), so nothing it reads can
// change under it and these take nothing; what was read before the
// transaction is as stale there as on PostgreSQL.

// lockPage is how many rows one statement names.
const lockPage = 1000

// hold makes a query hold the rows it reads until the transaction ends. The
// hold is the one an UPDATE takes (NO KEY UPDATE): it keeps out every other
// writer of the row, and not an INSERT of a row that references it, so an
// allocation adding an attempt neither waits for it nor can deadlock with
// it.
func (s Core) hold(q *sql.Selector) {
	if s.driver().Dialect() != dialect.SQLite {
		q.For(sql.LockNoKeyUpdate)
	}
}

func sortedUuids(ids []uuid.UUID) []uuid.UUID {
	out := slices.Clone(ids)
	slices.SortFunc(out, func(a, b uuid.UUID) int { return bytes.Compare(a[:], b[:]) })

	return slices.Compact(out)
}

// lockLaminae holds laminae, and their sets shared before them, each in the
// order of their ids, and answers the rows as they are once held. One that
// is gone is not in the answer.
//
// The sets come first because a placing (§7) holds the set and then writes
// every lamina of it in no order; holding the set shared keeps it out.
func (s Core) lockLaminae(ctx context.Context, ids ...uuid.UUID) (map[uuid.UUID]*ent.Lamina, error) {
	out := make(map[uuid.UUID]*ent.Lamina, len(ids))
	ids = sortedUuids(ids)

	var sets []uuid.UUID
	for page := range slices.Chunk(ids, lockPage) {
		// A lamina's set never changes, so it is read before anything is held.
		rows, err := s.ent(ctx).Lamina.Query().Where(lamina.IdIn(page...)).Select(lamina.FieldId, lamina.FieldSetId).All(ctx)
		if err != nil {
			return nil, err
		}
		for _, r := range rows {
			sets = append(sets, r.SetId)
		}
	}
	for page := range slices.Chunk(sortedUuids(sets), lockPage) {
		q := s.ent(ctx).Set.Query().Where(entset.IdIn(page...)).Order(ent.Asc(entset.FieldId))
		if s.driver().Dialect() != dialect.SQLite {
			q.Modify(func(q *sql.Selector) { q.ForShare() })
		}
		if _, err := q.Ids(ctx); err != nil {
			return nil, err
		}
	}
	for page := range slices.Chunk(ids, lockPage) {
		q := s.ent(ctx).Lamina.Query().Where(lamina.IdIn(page...)).Order(ent.Asc(lamina.FieldId))
		q.Modify(s.hold)
		rows, err := q.All(ctx)
		if err != nil {
			return nil, err
		}
		for _, r := range rows {
			out[r.Id] = r
		}
	}

	return out, nil
}

// lockLamina is lockLaminae for one; nil when it is gone.
func (s Core) lockLamina(ctx context.Context, id uuid.UUID) (*ent.Lamina, error) {
	rows, err := s.lockLaminae(ctx, id)

	return rows[id], err
}

// lockLaminaAt holds the lamina whose file is at a location, nil when there
// is none: also when it stopped being there while its lock was waited for,
// since a file that is no longer its lamina's is a duplicate's.
func (s Core) lockLaminaAt(ctx context.Context, sinkId uuid.UUID, key string) (*ent.Lamina, error) {
	at, err := s.ent(ctx).Lamina.Query().Where(lamina.SinkIdEQ(sinkId), lamina.LaminaKeyEQ(key)).First(ctx)
	if ent.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	row, err := s.lockLamina(ctx, at.Id)
	if err != nil || row == nil || row.SinkId != sinkId || row.LaminaKey != key {
		return nil, err
	}

	return row, nil
}

// lockRate holds a source for a transaction that folds a commit into its
// observed rate (observe), before it holds the lamina.
func (s Core) lockRate(ctx context.Context, id uuid.UUID) error {
	q := s.ent(ctx).Source.Query().Where(source.IdEQ(id))
	q.Modify(s.hold)
	_, err := q.Ids(ctx)

	return err
}

// lockSink holds a sink's row and answers it as it is then, for a
// transaction that writes back what it read of it: its labels, where an
// operator's one-shot requests are.
func (s Core) lockSink(ctx context.Context, id uuid.UUID) (*ent.Sink, error) {
	q := s.ent(ctx).Sink.Query().Where(sink.IdEQ(id))
	q.Modify(s.hold)

	return q.Only(ctx)
}
