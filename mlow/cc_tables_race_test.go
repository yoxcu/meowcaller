package mlow

import (
	"sync"
	"testing"
)

// Encoders of several calls may be the first to need the tables at the same time (-race).
func TestLoadCcTablesConcurrently(t *testing.T) {
	var wg sync.WaitGroup
	got := make([]*CcTables, 8)
	for i := range got {
		wg.Go(func() { got[i] = LoadCcTables() })
	}
	wg.Wait()
	for _, tables := range got {
		if tables == nil || tables != got[0] {
			t.Fatal("the encoders do not share one set of tables")
		}
	}
}
