package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

type config struct {
	dataDir       string
	downloadDir   string
	qBittorrentURL string
	username      string
	password      string
	pollInterval  time.Duration
}

func loadConfig() config {
	interval := 15 * time.Second
	if raw := strings.TrimSpace(os.Getenv("HOLYARRS_PLUGIN_SETTING_POLL_INTERVAL")); raw != "" {
		if seconds, err := time.ParseDuration(raw + "s"); err == nil && seconds >= 5*time.Second && seconds <= 5*time.Minute {
			interval = seconds
		}
	}

	return config{
		dataDir:        os.Getenv("HOLYARRS_PLUGIN_DATA"),
		downloadDir:    os.Getenv("HOLYARRS_PLUGIN_FOLDER_DOWNLOADS"),
		qBittorrentURL: strings.TrimRight(strings.TrimSpace(os.Getenv("HOLYARRS_PLUGIN_SETTING_QBITTORRENT_URL")), "/"),
		username:       os.Getenv("HOLYARRS_PLUGIN_SETTING_QBITTORRENT_USERNAME"),
		password:       os.Getenv("HOLYARRS_PLUGIN_SETTING_QBITTORRENT_PASSWORD"),
		pollInterval:   interval,
	}
}

func validateConfig(cfg config) error {
	if cfg.dataDir == "" {
		return os.ErrNotExist
	}
	if cfg.downloadDir == "" {
		return os.ErrNotExist
	}
	if cfg.qBittorrentURL == "" {
		return os.ErrInvalid
	}
	if cfg.username == "" || cfg.password == "" {
		return os.ErrPermission
	}
	return nil
}

func main() {
	cfg := loadConfig()
	if err := validateConfig(cfg); err != nil {
		log.Printf("configuration incomplete; check the approved downloads folder and qBittorrent settings (reason: %v)", err)
		// Keep the process alive so the owner can correct settings without a crash loop.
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
			// The first implementation milestone will add HolyArrs hook polling,
			// qBittorrent reconciliation and partial-file inspection here.
		}
	}
}
