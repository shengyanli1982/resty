package resty

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

// TestMain installs the package-wide goroutine-leak guard (14-testing §2.6;
// roadmap §8 quality gate, effective from M1). goleak's default filters
// already skip the testing-framework goroutines and the running goroutine
// itself, so no options are required at this stage.
func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

// TestLeakPlaceholder guarantees that `go test -run TestLeak` matches at
// least one test, so the TestMain guard is exercised by the leak gate even
// before the fine-grained cases land. New is a pure constructor and starts
// no goroutines, so this test cannot trip goleak itself.
func TestLeakPlaceholder(t *testing.T) {
	require.NotNil(t, New())
}

// M3-08: T-89~T-92 (fine-grained goleak.VerifyNone cases) land here
