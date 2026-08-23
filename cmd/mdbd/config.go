package main

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

// Config is a node's full configuration, loaded from a YAML file. It
// replaces CLI flags entirely — a node is started as
// `mdbd -config path/to/config.yaml`.
//
// There is no `role` field. Every node is a "candidate": identical code,
// runtime-decided via ZooKeeper election which one is currently leader.
// See election.go.
type Config struct {
	Addr string `yaml:"addr"`    // address this node listens on, e.g. ":9001"
	WAL  string `yaml:"wal"`     // path to this node's WAL file
	ZK   string `yaml:"zk_addr"` // ZooKeeper address; required — leader election has no meaning without it

	// SyncAcks: while leader, how many followers must ack a write before
	// it's confirmed to the client (semi-sync). 0 (default) means async:
	// the client gets OK as soon as this node's own WAL append succeeds,
	// with no wait on any follower.
	SyncAcks int `yaml:"sync_acks"`
	// SyncTimeoutRaw is the YAML-facing duration string (e.g. "2s"); parsed
	// into SyncTimeout below. Only meaningful when SyncAcks > 0.
	SyncTimeoutRaw string `yaml:"sync_timeout"`
	SyncTimeout    time.Duration

	// ReadTimeout/WriteTimeout bound how long a single conn.Read/conn.Write
	// on a client-facing Get/Set/Delete request-response cycle may take
	// before the server gives up on that connection with an error. Applied
	// only to normal client connections — never to a replication connection,
	// which is expected to sit idle between writes and would otherwise time
	// out for a reason that isn't actually a problem.
	ReadTimeoutRaw  string `yaml:"read_timeout"`
	WriteTimeoutRaw string `yaml:"write_timeout"`
	ReadTimeout     time.Duration
	WriteTimeout    time.Duration
}

func loadConfig(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read config: %w", err)
	}

	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return Config{}, fmt.Errorf("parse config: %w", err)
	}

	if cfg.Addr == "" {
		return Config{}, fmt.Errorf("config: addr is required")
	}
	if cfg.WAL == "" {
		return Config{}, fmt.Errorf("config: wal is required")
	}
	if cfg.ZK == "" {
		return Config{}, fmt.Errorf("config: zk_addr is required (leader election needs ZooKeeper)")
	}

	if cfg.SyncAcks > 0 {
		d, err := parseDurationDefault(cfg.SyncTimeoutRaw, "2s", "sync_timeout")
		if err != nil {
			return Config{}, err
		}
		cfg.SyncTimeout = d
	}

	readTimeout, err := parseDurationDefault(cfg.ReadTimeoutRaw, "30s", "read_timeout")
	if err != nil {
		return Config{}, err
	}
	cfg.ReadTimeout = readTimeout

	writeTimeout, err := parseDurationDefault(cfg.WriteTimeoutRaw, "30s", "write_timeout")
	if err != nil {
		return Config{}, err
	}
	cfg.WriteTimeout = writeTimeout

	return cfg, nil
}

func parseDurationDefault(raw, fallback, field string) (time.Duration, error) {
	if raw == "" {
		raw = fallback
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("config: invalid %s %q: %w", field, raw, err)
	}
	return d, nil
}
