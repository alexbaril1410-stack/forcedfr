package main

import (
	"encoding/json"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"
)

func TestManifestRequestsOnlyRequiredPluginPermissions(t *testing.T) {
	raw, err := os.ReadFile("holyarrs-plugin.json")
	if err != nil {
		t.Fatal(err)
	}
	var manifest struct {
		Access struct {
			Actions []string `json:"actions"`
			Events  []string `json:"events"`
		} `json:"access"`
		Settings []struct { Key string `json:"key"` } `json:"settings"`
		MinAppVersion string `json:"min_app_version"`
	}
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatal(err)
	}

	if manifest.MinAppVersion != "1.4.0" { t.Fatalf("minimum HolyArrs version = %q, want 1.4.0", manifest.MinAppVersion) }
	actions := append([]string(nil), manifest.Access.Actions...)
	sort.Strings(actions)
	wantActions := []string{
		"alerts.webhooks.send",
		"downloads.change",
		"downloads.control",
		"downloads.delete",
		"downloads.read",
		"library.read",
		"pages.add",
	}
	sort.Strings(wantActions)
	if !reflect.DeepEqual(actions, wantActions) {
		t.Fatalf("manifest actions = %v, want least-privilege set %v", actions, wantActions)
	}

	if !reflect.DeepEqual(manifest.Access.Events, []string{"download.grab"}) {
		t.Fatalf("manifest events = %v, want only download.grab", manifest.Access.Events)
	}
	for _, setting := range manifest.Settings {
		if setting.Key == "required_audio_languages" { t.Fatal("audio language setting must not be exposed") }
		if strings.HasPrefix(setting.Key, "qbittorrent_") { t.Fatalf("qBittorrent setting must not be exposed: %s", setting.Key) }
	}
}
