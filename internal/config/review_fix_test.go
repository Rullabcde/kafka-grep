package config

import (
	"strings"
	"testing"
)

func TestLoadDuplicateTopic(t *testing.T) {
	p := write(t, `{"index":[{"topic":"news"},{"topic":"news","field":"other"}]}`)
	if _, err := Load(p, env(nil)); err == nil || !strings.Contains(err.Error(), "news") {
		t.Fatalf("err = %v", err)
	}
}
