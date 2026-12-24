package database

import (
	"os"
	"strconv"
	"testing"
)

// TestOpenReadWriteSetsJournalSizeLimit guards #257: the read-write
// connection must carry journal_size_limit so the WAL file is truncated
// after each reset instead of keeping its high-water mark.
func TestOpenReadWriteSetsJournalSizeLimit(t *testing.T) {
	db, err := OpenReadWrite(tempDBPath(t))
	if err != nil {
		t.Fatalf("OpenReadWrite: %v", err)
	}
	defer db.Close()

	var got int64
	if err := db.QueryRow("PRAGMA journal_size_limit").Scan(&got); err != nil {
		t.Fatalf("read journal_size_limit: %v", err)
	}
	want, _ := strconv.ParseInt(walJournalSizeLimit, 10, 64)
	if got != want {
		t.Fatalf("journal_size_limit = %d, want %d", got, want)
	}
}

// TestJournalSizeLimitShrinksWALAfterCheckpoint shows the limit doing its
// job: a WAL grown well past the limit is cut back to at most the limit by
// a TRUNCATE checkpoint followed by the next write.
func TestJournalSizeLimitShrinksWALAfterCheckpoint(t *testing.T) {
	path := tempDBPath(t)
	db, err := OpenReadWrite(path)
	if err != nil {
		t.Fatalf("OpenReadWrite: %v", err)
	}
	defer db.Close()

	// A small limit keeps the test fast; the mechanism is the same.
	if _, err := db.Exec("PRAGMA journal_size_limit = 65536"); err != nil {
		t.Fatalf("set limit: %v", err)
	}
	if _, err := db.Exec("PRAGMA wal_autocheckpoint = 0"); err != nil {
		t.Fatalf("disable autocheckpoint: %v", err)
	}
	if _, err := db.Exec("CREATE TABLE t (v BLOB)"); err != nil {
		t.Fatalf("create: %v", err)
	}
	blob := make([]byte, 8192)
	for i := 0; i < 200; i++ {
		if _, err := db.Exec("INSERT INTO t (v) VALUES (?)", blob); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	before := walSize(t, path)
	if before <= 65536 {
		t.Fatalf("setup: WAL only %d bytes, want it well past the limit", before)
	}

	if _, err := db.Exec("PRAGMA wal_checkpoint(TRUNCATE)"); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	if _, err := db.Exec("INSERT INTO t (v) VALUES (?)", blob); err != nil {
		t.Fatalf("insert after checkpoint: %v", err)
	}
	after := walSize(t, path)
	if after > 65536 {
		t.Fatalf("WAL %d bytes after checkpoint, want <= 65536 (was %d)", after, before)
	}
}

func walSize(t *testing.T, dbPath string) int64 {
	t.Helper()
	fi, err := os.Stat(dbPath + "-wal")
	if err != nil {
		t.Fatalf("stat WAL: %v", err)
	}
	return fi.Size()
}
