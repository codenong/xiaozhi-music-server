package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

type Config struct {
	ListenAddr      string  `json:"listen_addr"`
	BaseURL         string  `json:"base_url"`
	DataDir         string  `json:"data_dir"`
	MaxDiskGB       float64 `json:"max_disk_gb"`
	DownloadWorkers int     `json:"download_workers"`
}

func Load() (*Config, error) {
	cfg := &Config{
		ListenAddr:      ":8090",
		BaseURL:         "http://127.0.0.1:8090",
		DataDir:         "./data",
		MaxDiskGB:       50,
		DownloadWorkers: 10,
	}

	if cfgFile := os.Getenv("CONFIG_FILE"); cfgFile != "" {
		raw, err := os.ReadFile(cfgFile)
		if err != nil {
			return nil, err
		}
		if err := json.Unmarshal(raw, cfg); err != nil {
			return nil, err
		}
	}

	if v := os.Getenv("LISTEN_ADDR"); v != "" {
		cfg.ListenAddr = v
	}
	if v := os.Getenv("BASE_URL"); v != "" {
		cfg.BaseURL = strings.TrimRight(v, "/")
	} else {
		cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	}
	if v := os.Getenv("DATA_DIR"); v != "" {
		cfg.DataDir = v
	}
	if v := os.Getenv("MAX_DISK_GB"); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil && f > 0 {
			cfg.MaxDiskGB = f
		}
	}
	if v := os.Getenv("DOWNLOAD_WORKERS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			cfg.DownloadWorkers = n
		}
	}

	return cfg, nil
}

func (c *Config) DBPath() string {
	return filepath.Join(c.DataDir, "music.db")
}

func (c *Config) TracksDir() string {
	return filepath.Join(c.DataDir, "tracks")
}

func (c *Config) TmpDir() string {
	return filepath.Join(c.DataDir, "tracks", ".tmp")
}

func (c *Config) MaxDiskBytes() int64 {
	return int64(c.MaxDiskGB * 1024 * 1024 * 1024)
}
