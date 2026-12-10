package whatsmeow_service

import (
	"os"
	"path/filepath"
	"sync"
	"testing"

	_ "modernc.org/sqlite"

	"github.com/evolution-foundation/evolution-go/pkg/config"
)

// Every StartClient must reuse one container: creating one per (re)connection
// leaked a database pool each time.
func TestGetAuthContainerConcurrentCallsShareOne(t *testing.T) {
	sharedAuthContainerMu.Lock()
	sharedAuthContainer = nil
	sharedAuthContainerMu.Unlock()
	t.Cleanup(func() {
		sharedAuthContainerMu.Lock()
		sharedAuthContainer = nil
		sharedAuthContainerMu.Unlock()
	})

	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "dbdata"), 0o755); err != nil {
		t.Fatal(err)
	}
	w := whatsmeowService{config: &config.Config{}, exPath: dir}

	first, err := w.getAuthContainer()
	if err != nil {
		t.Fatalf("first call: %v", err)
	}

	const calls = 50
	got := make([]any, calls)
	var wg sync.WaitGroup
	for i := 0; i < calls; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			c, err := w.getAuthContainer()
			if err != nil {
				t.Errorf("call %d: %v", i, err)
				return
			}
			got[i] = c
		}(i)
	}
	wg.Wait()

	for i, c := range got {
		if c != any(first) {
			t.Fatalf("call %d returned a different container", i)
		}
	}
}
