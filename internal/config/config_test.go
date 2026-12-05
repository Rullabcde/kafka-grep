package config

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func env(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func write(t *testing.T, s string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(p, []byte(s), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestLoadDefaults(t *testing.T) {
	c, err := Load(filepath.Join(t.TempDir(), "absent.json"), env(map[string]string{"HOME": "/h"}))
	if err != nil {
		t.Fatal(err)
	}
	want := Config{Brokers: []string{"localhost:9092"}, Server: "http://127.0.0.1:8080", Listen: "127.0.0.1:8080", DataDir: "/h/.local/share/kg"}
	if !reflect.DeepEqual(c, want) {
		t.Fatalf("got %+v", c)
	}
}

func TestLoadFileAndFieldDefault(t *testing.T) {
	p := write(t, `{"brokers":["a:1"],"index":[{"topic":"news"},{"topic":"o","field":"data.id"}]}`)
	c, err := Load(p, env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if c.Brokers[0] != "a:1" || c.Field("news") != "id" || c.Field("o") != "data.id" || c.Field("other") != "id" {
		t.Fatalf("got %+v", c)
	}
}

func TestLoadEnvOverrides(t *testing.T) {
	p := write(t, `{"brokers":["a:1"],"server":"http://x:1","listen":"x:1"}`)
	c, err := Load(p, env(map[string]string{"KG_BROKERS": "b:1, c:2", "KG_SERVER": "http://y:2", "KG_LISTEN": "0.0.0.0:9"}))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(c.Brokers, []string{"b:1", "c:2"}) || c.Server != "http://y:2" || c.Listen != "0.0.0.0:9" {
		t.Fatalf("got %+v", c)
	}
}

func TestLoadExpandsTilde(t *testing.T) {
	p := write(t, `{"data_dir":"~/idx"}`)
	c, err := Load(p, env(map[string]string{"HOME": "/h"}))
	if err != nil || c.DataDir != "/h/idx" {
		t.Fatalf("got %q %v", c.DataDir, err)
	}
}

func TestLoadBadJSON(t *testing.T) {
	p := write(t, `{nope`)
	if _, err := Load(p, env(nil)); err == nil || !strings.Contains(err.Error(), p) {
		t.Fatalf("err = %v", err)
	}
}
