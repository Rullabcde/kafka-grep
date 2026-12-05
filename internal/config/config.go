// Package config loads the kg config file and environment overrides.
package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

const DefaultField = "id"

type IndexTopic struct {
	Topic string `json:"topic"`
	Field string `json:"field"`
}

type Config struct {
	Brokers []string     `json:"brokers"`
	Server  string       `json:"server"`
	Listen  string       `json:"listen"`
	DataDir string       `json:"data_dir"`
	Index   []IndexTopic `json:"index"`
	// AllowedHosts are extra host names the web server answers to.
	AllowedHosts []string `json:"allowed_hosts"`
}

// Field returns the ID field configured for a topic.
func (c Config) Field(topic string) string {
	for _, t := range c.Index {
		if t.Topic == topic {
			return t.Field
		}
	}
	return DefaultField
}

// DefaultPath is where the config file lives unless --config says otherwise.
func DefaultPath(getenv func(string) string) string {
	return filepath.Join(getenv("HOME"), ".config", "kg", "config.json")
}

// Load reads path (a missing file means defaults) and applies KG_BROKERS,
// KG_SERVER and KG_LISTEN.
func Load(path string, getenv func(string) string) (Config, error) {
	var c Config
	b, err := os.ReadFile(path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		return c, fmt.Errorf("config %s: %w", path, err)
	default:
		if err := json.Unmarshal(b, &c); err != nil {
			return c, fmt.Errorf("config %s: %w", path, err)
		}
	}
	if v := getenv("KG_BROKERS"); v != "" {
		c.Brokers = nil
		for _, s := range strings.Split(v, ",") {
			if s = strings.TrimSpace(s); s != "" {
				c.Brokers = append(c.Brokers, s)
			}
		}
	}
	override := func(dst *string, key, def string) {
		if v := getenv(key); v != "" {
			*dst = v
		}
		if *dst == "" {
			*dst = def
		}
	}
	override(&c.Server, "KG_SERVER", "http://127.0.0.1:8080")
	override(&c.Listen, "KG_LISTEN", "127.0.0.1:8080")
	if len(c.Brokers) == 0 {
		c.Brokers = []string{"localhost:9092"}
	}
	if c.DataDir == "" {
		c.DataDir = "~/.local/share/kg"
	}
	if rest, ok := strings.CutPrefix(c.DataDir, "~/"); ok {
		c.DataDir = filepath.Join(getenv("HOME"), rest)
	}
	seen := map[string]bool{}
	for i := range c.Index {
		if c.Index[i].Topic == "" {
			return c, fmt.Errorf("config %s: index entry %d has no topic", path, i+1)
		}
		if seen[c.Index[i].Topic] {
			return c, fmt.Errorf("config %s: topic %q is listed twice in index", path, c.Index[i].Topic)
		}
		seen[c.Index[i].Topic] = true
		if c.Index[i].Field == "" {
			c.Index[i].Field = DefaultField
		}
	}
	return c, nil
}
