package main

import (
	"encoding/json"
	"math/rand"
	"testing"
)

func TestBuildRecord(t *testing.T) {
	b := buildRecord(7, 30000, rand.New(rand.NewSource(1)))
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if m["id"] != "id-0000000007" {
		t.Fatalf("id = %v", m["id"])
	}
	if len(b) < 30000 {
		t.Fatalf("len = %d, want >= 30000", len(b))
	}
}
