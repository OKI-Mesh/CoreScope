package multibyte_test

import (
	"os"
	"testing"

	"github.com/OKI-Mesh/CoreScope/internal/database/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }
