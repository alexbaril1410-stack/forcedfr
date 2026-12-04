package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

const maxDownloadVolumes = 10

type config struct {
	dataDir        string
	downloadDirs   []string
	qBittorrentURL string
	username       string
	password       string
	pollInterval   time.Duration
}

func loadConfig() config {
	interval := 15 * time.Second
	if raw := strings.TrimSpace(os.Getenv("HOLYARRS_PLUGIN_SETTING_POLL_INTERVAL")); raw != "" {
		if seconds, err := time.ParseDuration(raw + "s"); err == nil && seconds >= 5*time.Second && seconds <= 5*time.Minute {
			interval = seconds
		}
	}

	cfg := config{
		dataDir:        os.Getenv("HOLYARRS_PLUGIN_DATA"),
		qBittorrentURL: strings.TrimRight(strings.TrimSpace(os.Getenv("HOLYARRS_PLUGIN_SETTING_QBITTORRENT_URL")), "/"),
		username:       os.Getenv("HOLYARRS_PLUGIN_SETTING_QBITTORRENT_USERNAME"),
		password:       os.Getenv("HOLYARRS_PLUGIN_SETTING_QBITTORRENT_PASSWORD"),
		pollInterval:   interval,
	}

	for i := 1; i <= maxDownloadVolumes; i++ {
		name := "DOWNLOADS"
		if i > 1 {
			name = fmt.Sprintf("DOWNLOADS_%d", i)
		}
		if path := strings.TrimSpace(os.Getenv("HOLYARRS_PLUGIN_FOLDER_" + name)); path != "" {
			cfg.downloadDirs = append(cfg.downloadDirs, filepath.Clean(path))
		}
	}
	return cfg
}

func validateConfig(cfg config) error {
	if cfg.dataDir == "" {
		return fmt.Errorf("HOLYARRS_PLUGIN_DATA is missing")
	}
	if len(cfg.downloadDirs) == 0 {
		return fmt.Errorf("no approved qBittorrent download folder is available")
	}
	for _, dir := range cfg.downloadDirs {
		info, err := os.Stat(dir)
		if err != nil {
			return fmt.Errorf("approved download folder is not accessible: %w", err)
		}
		if !info.IsDir() {
			return fmt.Errorf("approved download path is not a directory")
		}
	}
	if cfg.qBittorrentURL == "" {
		return fmt.Errorf("qBittorrent Web API address is missing")
	}
	if cfg.username == "" || cfg.password == "" {
		return fmt.Errorf("qBittorrent credentials are incomplete")
	}
	return nil
}

func main() {
	cfg := loadConfig()
	if err := validateConfig(cfg); err != nil {
		log.Printf("configuration incomplete: %v", err)
		// Keep the process alive so the owner can correct settings without a crash loop.
	} else {
		log.Printf("configuration loaded: %d approved download volume(s)", len(cfg.downloadDirs))
	}

	if cfg.dataDir != "" {
		if err := os.MkdirAll(filepath.Clean(cfg.dataDir), 0o700); err != nil {
			log.Printf("cannot prepare plugin data directory: %v", err)
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()

	log.Printf("Forced Detect started; monitoring is not enabled until the integration layer is implemented")
	ticker := time.NewTicker(cfg.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Print("stopping")
			return
		case <-ticker.C:
			// The next milestone adds HolyArrs hook polling, qBittorrent
			// reconciliation and partial-file inspection.
		}
	}
}
