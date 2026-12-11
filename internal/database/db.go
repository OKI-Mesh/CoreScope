package database

import (
	"github.com/OKI-Mesh/CoreScope/internal/database/pgdb"
	"github.com/OKI-Mesh/CoreScope/internal/dbconn"
)

// DB runs CoreScope's queries and holds the business logic around them. It
// does not open, size or close connections: it is given a *dbconn.Conn.
type DB struct {
	conn *dbconn.Conn // nil inside a transaction
	q    *pgdb.Queries
}

// New returns a DB that runs on conn.
func New(conn *dbconn.Conn) *DB {
	return &DB{conn: conn, q: conn.Queries()}
}

// Conn returns the connection the DB was built on. It is for tests and the ETL,
// which need raw SQL or a database/sql handle.
func (db *DB) Conn() *dbconn.Conn { return db.conn }

// Close closes the connection the DB was built on.
func (db *DB) Close() { db.conn.Close() }
