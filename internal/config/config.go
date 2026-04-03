package config

import (
	"fmt"
	"os"
	"strconv"
	"time"

	"gopkg.in/yaml.v3"
)

// QueueConfig holds per-queue worker settings.
type QueueConfig struct {
	Concurrency  int           `yaml:"concurrency"`
	PollInterval time.Duration `yaml:"poll_interval"`
}

// Config holds all application configuration.
type Config struct {
	DatabaseURL        string                 `yaml:"database_url"`
	ServerPort         int                    `yaml:"server_port"`
	Queues             map[string]QueueConfig `yaml:"queues"`
	DefaultMaxAttempts int                    `yaml:"default_max_attempts"`
	ShutdownTimeout    time.Duration          `yaml:"shutdown_timeout"`
}

// Load reads configuration from environment variables,
// optionally overlaying values from a YAML file specified
// by RELAY_CONFIG_PATH.
func Load() (*Config, error) {
	cfg := &Config{
		DatabaseURL:        "postgres://relay:relay@localhost:5432/relay?sslmode=disable",
		ServerPort:         8080,
		DefaultMaxAttempts: 3,
		ShutdownTimeout:    30 * time.Second,
		Queues: map[string]QueueConfig{
			"default": {Concurrency: 5, PollInterval: time.Second},
		},
	}

	if path := os.Getenv("RELAY_CONFIG_PATH"); path != "" {
		if err := loadYAML(path, cfg); err != nil {
			return nil, fmt.Errorf("config: load yaml: %w", err)
		}
	}

	applyEnv(cfg)

	if cfg.DatabaseURL == "" {
		return nil, fmt.Errorf("config: RELAY_DATABASE_URL is required")
	}

	return cfg, nil
}

func loadYAML(path string, cfg *Config) error {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open %s: %w", path, err)
	}
	defer f.Close()

	if err := yaml.NewDecoder(f).Decode(cfg); err != nil {
		return fmt.Errorf("decode %s: %w", path, err)
	}
	return nil
}

func applyEnv(cfg *Config) {
	if v := os.Getenv("RELAY_DATABASE_URL"); v != "" {
		cfg.DatabaseURL = v
	}
	if v := os.Getenv("RELAY_PORT"); v != "" {
		if port, err := strconv.Atoi(v); err == nil {
			cfg.ServerPort = port
		}
	}
	if v := os.Getenv("RELAY_DEFAULT_MAX_ATTEMPTS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			cfg.DefaultMaxAttempts = n
		}
	}
	if v := os.Getenv("RELAY_SHUTDOWN_TIMEOUT"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.ShutdownTimeout = d
		}
	}
}
