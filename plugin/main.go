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
	holyArrsTarget string
	holyArrsToken  string
	dataDir        string
	downloadDirs   []string
	qBittorrentURL string
	username       string
	password       string
	pollInterval   time.Duration
	pathResolver *downloadPathResolver
	pathResolverErr error
}

func loadConfig() config {
	interval := 15 * time.Second
	if raw := strings.TrimSpace(os.Getenv("HOLYARRS_PLUGIN_SETTING_POLL_INTERVAL")); raw != "" {
		if seconds, err := time.ParseDuration(raw + "s"); err == nil && seconds >= 5*time.Second && seconds <= 5*time.Minute {
			interval = seconds
		}
	}

	cfg := config{
		holyArrsTarget: strings.TrimRight(strings.TrimSpace(os.Getenv("HOLYARRS_PLUGIN_TARGET")), "/"),
		holyArrsToken:  strings.TrimSpace(os.Getenv("HOLYARRS_PLUGIN_TOKEN")),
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
	cfg.pathResolver, cfg.pathResolverErr = newDownloadPathResolver(os.Getenv("HOLYARRS_PLUGIN_SETTING_QBITTORRENT_PATH_MAPPINGS"), cfg.downloadDirs)
	return cfg
}

func validateConfig(cfg config) error {
	if cfg.holyArrsTarget == "" || cfg.holyArrsToken == "" {
		return fmt.Errorf("HolyArrs API target or plugin token is missing")
	}
	if cfg.dataDir == "" {
		return fmt.Errorf("HOLYARRS_PLUGIN_DATA is missing")
	}
	if len(cfg.downloadDirs) == 0 {
		return fmt.Errorf("no approved qBittorrent download folder is available")
	}
	if cfg.pathResolverErr != nil {
		return fmt.Errorf("invalid qBittorrent path mappings: %w", cfg.pathResolverErr)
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
	if cfg.dataDir != "" {
		if err := os.MkdirAll(filepath.Clean(cfg.dataDir), 0o700); err != nil {
			log.Print("cannot prepare plugin data directory; persistent processing may be unavailable")
		}
	}
	for _, diagnostic := range diagnoseConfiguration(cfg) {
		status := "OK"
		if !diagnostic.OK {
			status = "ERREUR"
		}
		log.Printf("configuration [%s] %s: %s", status, diagnostic.Name, diagnostic.Message)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()

	api, apiErr := newHolyArrsClient(cfg.holyArrsTarget, cfg.holyArrsToken)
	if apiErr != nil {
		log.Printf("HolyArrs API client unavailable: %v", apiErr)
	} else {
		log.Print("HolyArrs API client configured")
	}
	state := newEventState(cfg.dataDir)
	if err := state.load(); err != nil {
		log.Printf("could not load event checkpoint: %v", err)
	}
	qbit, qbitErr := newQBittorrentClient(cfg.qBittorrentURL, cfg.username, cfg.password)
	if qbitErr != nil {
		log.Printf("qBittorrent client unavailable: %v", qbitErr)
	} else {
		log.Print("qBittorrent Web API client configured")
	}
	if api != nil {
		checkCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		active, err := api.reconcile(checkCtx)
		cancel()
		if err != nil {
			log.Printf("HolyArrs connectivity check failed; verify the internal API permission and plugin token: %v", err)
		} else {
			log.Printf("HolyArrs connectivity check passed: %d active download(s) visible", active)
		}
	}
	if qbit != nil {
		checkCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := qbit.ensureLogin(checkCtx)
		cancel()
		if err != nil {
			log.Printf("qBittorrent connectivity check failed; verify the allowed host, address, port, Web UI and credentials: %v", err)
		} else {
			log.Printf("qBittorrent connectivity check passed (version %s, Web API %s)", qbit.version, qbit.webAPIVersion)
		}
	}
	pending := newPendingGrabStore(cfg.dataDir)
	if err := pending.load(); err != nil {
		log.Printf("could not load pending grab events: %v", err)
	}
	inspections := newInspectionStore(cfg.dataDir)
	if err := inspections.load(); err != nil {
		log.Printf("could not load inspection results: %v", err)
	}
	optionStore := newTorrentOptionStore(cfg.dataDir)
	if err := optionStore.load(); err != nil {
		log.Printf("could not load qBittorrent option snapshots: %v", err)
	}
	if qbit != nil {
		for _, snapshot := range optionStore.list() {
			restoreCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
			if err := qbit.restorePartialInspection(restoreCtx, snapshot.Hash, optionStore); err != nil {
				log.Printf("could not restore interrupted qBittorrent inspection for hash %q: %v", snapshot.Hash, err)
			}
			cancel()
		}
	}
	go readPluginEvents(ctx, os.Stdin, state, api, qbit, pending, cfg.pathResolver, inspections, optionStore)
	go serveInspectionPage(ctx, api, inspections)

	log.Printf("Forced Detect started; HolyArrs event stream connected to stdin")
	ticker := time.NewTicker(cfg.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			if qbit != nil {
				restoreCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				for _, snapshot := range optionStore.list() {
					if err := qbit.restorePartialInspection(restoreCtx, snapshot.Hash, optionStore); err != nil {
						log.Printf("could not restore qBittorrent settings during shutdown for hash %q: %v", snapshot.Hash, err)
					}
				}
				cancel()
			}
			log.Print("stopping")
			return
		case <-ticker.C:
			qbitReconcileCtx, qbitCancel := context.WithTimeout(ctx, 5*time.Second)
			if err := reconcileMissingTorrentSnapshots(qbitReconcileCtx, qbit, optionStore); err != nil {
				log.Printf("qBittorrent snapshot reconciliation will be retried: %v", err)
			}
			qbitCancel()
			if api == nil {
				continue
			}
			reconcileCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
			active, err := api.reconcile(reconcileCtx)
			if err != nil {
				cancel()
				log.Printf("HolyArrs reconciliation failed: %v", err)
				continue
			}
			log.Printf("HolyArrs reconciliation: %d active torrent download(s)", active)
			if resumedRows, rowsErr := api.downloads(reconcileCtx); rowsErr != nil {
				log.Printf("could not verify manually resumed REVIEW downloads: %v", rowsErr)
			} else if count := recordManuallyResumedReviews(inspections, resumedRows); count > 0 {
				log.Printf("recorded %d manually resumed REVIEW download(s)", count)
			}
			processPendingGrabEvents(ctx, pending, api, qbit, cfg.pathResolver, inspections, optionStore)
			if required, _ := state.reconciliationRequired(); required {
				if err := queueMissedDownloadRecovery(reconcileCtx, api, pending, inspections, state); err != nil {
					log.Printf("full reconciliation after missed HolyArrs events will be retried: %v", err)
				} else {
					processPendingGrabEvents(ctx, pending, api, qbit, cfg.pathResolver, inspections, optionStore)
				}
			}
			pendingEventIDs := make(map[int64]bool)
			for _, ev := range pending.list() {
				pendingEventIDs[ev.ID] = true
			}
			for _, record := range inspections.list() {
				if pendingEventIDs[record.EventID] {
					continue
				}
				needsAction := record.ActionState == "pending" || record.ActionState == "review_pause_pending"
				needsNotification := record.NotificationState == "pending" &&
					(record.NotificationAttempts == 0 || !time.Now().Before(record.NotificationNextAttemptAt))
				if !needsAction && !needsNotification {
					continue
				}
				if !inspections.lock(inspectionStorageKey(record)) {
					continue
				}
				if needsNotification {
					if err := applyPendingNotification(reconcileCtx, api, inspections, record); err != nil {
						log.Printf("decision notification for download %d failed or will be retried: %v", record.DownloadID, err)
					}
					if updated, ok := inspections.get(inspectionStorageKey(record)); ok {
						record = updated
					}
				}
				if needsAction {
					if qbit == nil {
						if _, hasSnapshot := optionStore.get(record.Hash); hasSnapshot {
							log.Printf("cannot apply pending decision for download %d until qBittorrent is configured to restore its saved settings", record.DownloadID)
							inspections.end(inspectionStorageKey(record))
							continue
						}
					} else if err := qbit.restorePartialInspection(reconcileCtx, record.Hash, optionStore); err != nil {
						log.Printf("could not restore qBittorrent settings before pending decision for download %d: %v", record.DownloadID, err)
						inspections.end(inspectionStorageKey(record))
						continue
					}
					if err := applyPendingDecisionAction(reconcileCtx, api, inspections, record); err != nil {
						log.Printf("pending decision action for download %d will be retried: %v", record.DownloadID, err)
					}
				}
				inspections.end(inspectionStorageKey(record))
			}
			cancel()
		}
	}
}
