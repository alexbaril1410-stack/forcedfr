package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDiagnoseConfigurationReportsSafeVolumeAndMappingStatus(t *testing.T) {
	root := t.TempDir()
	downloads := filepath.Join(root, "downloads")
	data := filepath.Join(root, "data")
	if err := os.Mkdir(downloads, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(data, 0o700); err != nil {
		t.Fatal(err)
	}
	cfg := config{
		holyArrsTarget: "http://127.0.0.1:8080",
		holyArrsToken: "test-token",
		dataDir: data,
		downloadDirs: []string{downloads},
		qBittorrentURL: "http://127.0.0.1:8081",
		username: "user",
		password: "secret",
	}
	cfg.pathResolver, cfg.pathResolverErr = newDownloadPathResolver("", cfg.downloadDirs)
	results := diagnoseConfiguration(cfg)
	if len(results) != 5 {
		t.Fatalf("diagnostic count = %d, want 5: %+v", len(results), results)
	}
	for _, result := range results {
		if !result.OK {
			t.Errorf("%s unexpectedly failed: %s", result.Name, result.Message)
		}
		if result.Message == "" {
			t.Errorf("%s has no explanation", result.Name)
		}
	}
	for _, result := range results {
		if strings.Contains(result.Message, root) || strings.Contains(result.Message, "secret") || strings.Contains(result.Message, "test-token") {
			t.Errorf("%s leaked a path or credential: %q", result.Name, result.Message)
		}
	}
}

func TestDiagnoseConfigurationExplainsMissingMountAndBadMapping(t *testing.T) {
	cfg := config{
		dataDir: t.TempDir(),
		downloadDirs: []string{filepath.Join(t.TempDir(), "missing")},
		qBittorrentURL: "not-a-url",
		username: "user",
		password: "secret",
	}
	cfg.pathResolver, cfg.pathResolverErr = newDownloadPathResolver("/qbt=/etc", cfg.downloadDirs)
	results := diagnoseConfiguration(cfg)
	if len(results) != 5 {
		t.Fatalf("diagnostic count = %d, want 5: %+v", len(results), results)
	}
	wantOK := map[string]bool{
		"HolyArrs": false,
		"Dossier de données": true,
		"Volume de téléchargement 1": false,
		"Correspondance des chemins": false,
		"qBittorrent": false,
	}
	for _, result := range results {
		if result.OK != wantOK[result.Name] {
			t.Errorf("%s OK = %v, want %v: %+v", result.Name, result.OK, wantOK[result.Name], result)
		}
	}
}
