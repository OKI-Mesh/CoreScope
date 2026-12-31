package dbconn_test

import (
	"testing"

	"github.com/OKI-Mesh/CoreScope/internal/database/pgtest"
	"github.com/OKI-Mesh/CoreScope/internal/dbconn"
)

func TestOpenReadWriteConnects(t *testing.T) {
	ctx := t.Context()
	conn, err := dbconn.OpenReadWrite(ctx, pgtest.NewDatabase(t))
	if err != nil {
		t.Fatalf("OpenReadWrite(): %v", err)
	}
	defer conn.Close()

	if err := conn.Pool().Ping(ctx); err != nil {
		t.Errorf("expected pingable connection, got: %v", err)
	}
}

func TestOpenReadOnlyConnectsAndRefusesWrites(t *testing.T) {
	ctx := t.Context()
	dsn := pgtest.NewDatabase(t)
	rw, err := dbconn.OpenReadWrite(ctx, dsn)
	if err != nil {
		t.Fatalf("setup OpenReadWrite(): %v", err)
	}
	rw.Close()

	ro, err := dbconn.OpenReadOnly(ctx, dsn)
	if err != nil {
		t.Fatalf("OpenReadOnly(): %v", err)
	}
	defer ro.Close()

	if err := ro.Pool().Ping(ctx); err != nil {
		t.Errorf("expected pingable connection, got: %v", err)
	}
	if _, err := ro.Pool().Exec(ctx, `CREATE TABLE dbconn_write_probe (id int)`); err == nil {
		t.Error("a read-only connection accepted a write")
	}
}

func TestOpenReadOnlyFailsAgainstAMissingDatabase(t *testing.T) {
	ctx := t.Context()
	dsn := pgtest.WithDatabase(pgtest.NewDatabase(t), "does_not_exist")
	ro, err := dbconn.OpenReadOnly(ctx, dsn)
	if err != nil {
		return
	}
	ro.Close()
	t.Fatal("expected OpenReadOnly to fail against a nonexistent database")
}

func TestParseTargetHidesThePassword(t *testing.T) {
	got, err := dbconn.ParseTarget("postgres://corescope:s3cret@db.example:5433/mesh?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	want := dbconn.Target{User: "corescope", Host: "db.example", Port: 5433, Database: "mesh"}
	if got != want {
		t.Errorf("ParseTarget = %+v, want %+v", got, want)
	}
	if _, err := dbconn.ParseTarget("postgres://%zz"); err == nil {
		t.Error("an invalid DSN was accepted")
	}
}

func TestOpenSQLConnectsLazilyAndRejectsAMalformedDSN(t *testing.T) {
	ctx := t.Context()
	db, err := dbconn.OpenSQL(pgtest.NewDatabase(t))
	if err != nil {
		t.Fatalf("OpenSQL(): %v", err)
	}
	defer db.Close()
	if err := db.PingContext(ctx); err != nil {
		t.Errorf("expected a pingable handle, got: %v", err)
	}

	if _, err := dbconn.OpenSQL("postgres://%zz"); err == nil {
		t.Error("a malformed DSN was accepted")
	}

	unreachable, err := dbconn.OpenSQL("postgres://nobody:nothing@127.0.0.1:1/none?sslmode=disable&connect_timeout=2")
	if err != nil {
		t.Fatalf("an unreachable but well-formed DSN must not fail until the first query: %v", err)
	}
	defer unreachable.Close()
	if err := unreachable.PingContext(ctx); err == nil {
		t.Error("expected the first query against an unreachable server to fail")
	}
}

func TestOpenServerCapsStatementsAndIdleTransactions(t *testing.T) {
	ctx := t.Context()
	dsn := pgtest.NewDatabase(t)
	conn, err := dbconn.OpenServer(ctx, dsn)
	if err != nil {
		t.Fatalf("OpenServer(): %v", err)
	}
	defer conn.Close()

	for name, want := range map[string]string{
		"statement_timeout":                   "30s",
		"idle_in_transaction_session_timeout": "1min",
	} {
		var got string
		if err := conn.Pool().QueryRow(ctx, `SELECT current_setting($1)`, name).Scan(&got); err != nil {
			t.Fatalf("current_setting(%s): %v", name, err)
		}
		if got != want {
			t.Errorf("%s = %s, want %s", name, got, want)
		}
	}

	if _, err := conn.Pool().Exec(ctx, `CREATE TABLE dbconn_write_probe (id int)`); err == nil {
		t.Error("the server pool accepted a write")
	}
}

func TestOpenServerEndsAStatementThatRunsTooLong(t *testing.T) {
	ctx := t.Context()
	conn, err := dbconn.OpenServer(ctx, pgtest.NewDatabase(t))
	if err != nil {
		t.Fatalf("OpenServer(): %v", err)
	}
	defer conn.Close()

	if _, err := conn.Pool().Exec(ctx, `SET statement_timeout = '100ms'`); err != nil {
		t.Fatalf("lowering the timeout for the test: %v", err)
	}
	if _, err := conn.Pool().Exec(ctx, `SELECT pg_sleep(5)`); err == nil {
		t.Fatal("a statement past the timeout was not cancelled")
	}
}

func TestOpenReadWriteHasNoStatementTimeout(t *testing.T) {
	ctx := t.Context()
	conn, err := dbconn.OpenReadWrite(ctx, pgtest.NewDatabase(t))
	if err != nil {
		t.Fatalf("OpenReadWrite(): %v", err)
	}
	defer conn.Close()

	var got string
	if err := conn.Pool().QueryRow(ctx, `SELECT current_setting('statement_timeout')`).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != "0" {
		t.Errorf("statement_timeout = %s, want 0 (rollups run for minutes)", got)
	}
}
