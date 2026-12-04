package main

import (
	"path/filepath"
	"testing"
)

func TestRunInMemory(t *testing.T) {
	r, err := Run(200, 4, 4, "")
	if err != nil {
		t.Fatal(err)
	}
	if r.Jobs != 200 || r.Failed != 0 || r.Elapsed <= 0 || r.P50 > r.P99 || r.P99 > r.Max {
		t.Fatalf("unexpected result: %+v", r)
	}
}

func TestRunSQLite(t *testing.T) {
	r, err := Run(50, 2, 2, filepath.Join(t.TempDir(), "load.db"))
	if err != nil {
		t.Fatal(err)
	}
	if r.Failed != 0 {
		t.Fatalf("failed submits: %+v", r)
	}
}
