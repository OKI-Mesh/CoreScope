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
