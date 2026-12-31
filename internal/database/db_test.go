package database_test

import (
	"os"
	"testing"

	"github.com/OKI-Mesh/CoreScope/internal/database"
	"github.com/OKI-Mesh/CoreScope/internal/database/dbtest"
	"github.com/OKI-Mesh/CoreScope/internal/database/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

func newDB(t *testing.T) *database.DB { return dbtest.New(t) }
