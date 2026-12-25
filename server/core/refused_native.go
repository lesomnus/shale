//go:build !js

package core

import (
	"errors"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/ncruces/go-sqlite3"
)

// driverRefused reads the errors of the drivers a control plane runs on:
// pgx for PostgreSQL, and ncruces/go-sqlite3 for SQLite.
func driverRefused(err error) bool {
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		return pgRefused(pg.Code)
	}
	if pgconn.SafeToRetry(err) {
		return true
	}

	for _, code := range []sqlite3.ErrorCode{
		sqlite3.BUSY, sqlite3.LOCKED,
		// Interrupted is how a statement says its context ended while it ran.
		sqlite3.INTERRUPT,
		// The database's file, and the disk it is on.
		sqlite3.FULL, sqlite3.IOERR, sqlite3.READONLY, sqlite3.CANTOPEN, sqlite3.PERM, sqlite3.PROTOCOL,
		sqlite3.CORRUPT, sqlite3.NOTADB, sqlite3.NOMEM,
	} {
		if errors.Is(err, code) {
			return true
		}
	}

	return false
}
