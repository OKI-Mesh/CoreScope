// Package dbconn opens and closes Postgres connections. It is the only package
// that creates a pool; internal/database runs queries on whatever *Conn it is
// given and never opens, sizes or closes a pool itself.
package dbconn

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/OKI-Mesh/CoreScope/internal/database/pgdb"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
)

// Pool sizes. Each process opens one pool. The ingestor runs one ingest worker
// plus prune, neighbor-builder, metrics and stats writers; the server fans out
// about five requests per page. Both stay well under Postgres max_connections
// (default 100). Revisit after the cutover rehearsal.
const (
	maxConnsReadWrite = 10
	maxConnsReadOnly  = 10
)

// Server-side limits, set as Postgres session parameters so a stuck client
// cannot hold a connection (and its locks) forever. A statement timeout applies
// only to the web server: the ingestor and analytics run rollups that
// legitimately take minutes.
const (
	// ServerStatementTimeout caps one statement on the web server's pool.
	ServerStatementTimeout = 30 * time.Second
	// serverIdleInTransactionTimeout ends a server transaction that sits idle.
	serverIdleInTransactionTimeout = 60 * time.Second
	// writerIdleInTransactionTimeout ends a writer transaction that sits idle.
	// It is longer because a rollup does Go work between its statements.
	writerIdleInTransactionTimeout = 5 * time.Minute
)

// Conn is a pool of connections to one Postgres database.
type Conn struct {
	pool *pgxpool.Pool
}

// OpenReadWrite opens a connection pool to the Postgres database at connStr
// with CoreScope's standard read-write configuration. Does not touch schema
// state in any way: callers that need the database migrated or asserted-ready
// compose this with database.Migrate or database.AssertReady.
func OpenReadWrite(ctx context.Context, connStr string) (*Conn, error) {
	cfg, err := pgxpool.ParseConfig(connStr)
	if err != nil {
		return nil, fmt.Errorf("parsing connection string: %w", err)
	}
	cfg.MaxConns = maxConnsReadWrite
	setMilliseconds(cfg, "idle_in_transaction_session_timeout", writerIdleInTransactionTimeout)
	return open(ctx, cfg)
}

// OpenReadOnly opens connStr as a read-only Postgres connection pool: Postgres
// rejects any write on it (default_transaction_read_only = on). It has no
// statement timeout, for tools that scan a whole table. Does not assert
// readiness: callers needing that guarantee compose this with
// database.AssertReady.
func OpenReadOnly(ctx context.Context, connStr string) (*Conn, error) {
	cfg, err := readOnlyConfig(connStr)
	if err != nil {
		return nil, err
	}
	return open(ctx, cfg)
}

// OpenServer is OpenReadOnly for the web server: every statement is capped at
// ServerStatementTimeout and an idle transaction is ended after a minute, so a
// slow query or a stuck request cannot pin a connection.
func OpenServer(ctx context.Context, connStr string) (*Conn, error) {
	cfg, err := readOnlyConfig(connStr)
	if err != nil {
		return nil, err
	}
	setMilliseconds(cfg, "statement_timeout", ServerStatementTimeout)
	setMilliseconds(cfg, "idle_in_transaction_session_timeout", serverIdleInTransactionTimeout)
	return open(ctx, cfg)
}

func readOnlyConfig(connStr string) (*pgxpool.Config, error) {
	cfg, err := pgxpool.ParseConfig(connStr)
	if err != nil {
		return nil, fmt.Errorf("parsing connection string: %w", err)
	}
	cfg.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
	cfg.MaxConns = maxConnsReadOnly
	return cfg, nil
}

// setMillisecondsConn is setMilliseconds for a single connection config.
func setMillisecondsConn(cfg *pgx.ConnConfig, name string, d time.Duration) {
	cfg.RuntimeParams[name] = fmt.Sprintf("%d", d.Milliseconds())
}

// setMilliseconds sets a Postgres duration parameter on every connection the
// pool opens. Postgres reads a bare number as milliseconds.
func setMilliseconds(cfg *pgxpool.Config, name string, d time.Duration) {
	cfg.ConnConfig.RuntimeParams[name] = fmt.Sprintf("%d", d.Milliseconds())
}

func open(ctx context.Context, cfg *pgxpool.Config) (*Conn, error) {
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("opening db: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("pinging db: %w", err)
	}
	return &Conn{pool: pool}, nil
}

// Queries returns the generated queries bound to the pool.
func (c *Conn) Queries() *pgdb.Queries { return pgdb.New(c.pool) }

// Close closes the pool.
func (c *Conn) Close() { c.pool.Close() }

// Pool returns the pgx pool. It is for tests and the ETL, which need raw SQL;
// application code goes through database.DB.
func (c *Conn) Pool() *pgxpool.Pool { return c.pool }

// SQL returns a database/sql handle backed by the same pool. It exists for
// goose and other database/sql-only code. Closing it does not close the pool.
func (c *Conn) SQL() *sql.DB { return stdlib.OpenDBFromPool(c.pool) }

// MigrationLockTimeout is how long a statement on an OpenSQL handle waits for a
// lock before it fails. A migration that needs a lock on a busy table queues
// every later query behind it while it waits, so waiting forever turns one
// stuck transaction into an outage; failing after this long gives the table back
// and says which statement could not get its lock.
const MigrationLockTimeout = 30 * time.Second

// OpenSQL returns a database/sql handle for connStr, for goose and the schema
// checks, which take a *sql.DB. Its statements stop waiting for a lock after
// MigrationLockTimeout. It parses connStr up front, so a malformed one
// fails here, but it does not connect: the first query reports an unreachable
// server, which lets a caller retry until the database is up. The caller closes it.
func OpenSQL(connStr string) (*sql.DB, error) {
	cfg, err := pgx.ParseConfig(connStr)
	if err != nil {
		return nil, fmt.Errorf("parsing connection string: %w", err)
	}
	setMillisecondsConn(cfg, "lock_timeout", MigrationLockTimeout)
	return stdlib.OpenDB(*cfg), nil
}

// Target is where a DSN points, without the password.
type Target struct {
	User     string
	Host     string
	Port     uint16
	Database string
}

// ParseTarget reads the user, host, port and database name from a DSN so they
// can be logged without the password.
func ParseTarget(dsn string) (Target, error) {
	cfg, err := pgconn.ParseConfig(dsn)
	if err != nil {
		return Target{}, err
	}
	return Target{User: cfg.User, Host: cfg.Host, Port: cfg.Port, Database: cfg.Database}, nil
}
