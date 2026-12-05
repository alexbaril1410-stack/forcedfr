package main

import (
	"path/filepath"
	"testing"
)

func TestResolveSelectedVideoLocationForSingleFileTorrent(t *testing.T) {
	file := qBittorrentFile{Index: 0, Name: "Film.mkv"}
	root, relative, err := resolveSelectedVideoLocation("/downloads/Film.mkv", []qBittorrentFile{file}, file)
	if err != nil {
		t.Fatal(err)
	}
	if root != "/downloads" || relative != "Film.mkv" {
		t.Fatalf("location = %q + %q", root, relative)
	}
}

func TestResolveSelectedVideoLocationForMultiFileTorrent(t *testing.T) {
	file := qBittorrentFile{Index: 2, Name: "Season 1/Episode 02.mkv"}
	contentRoot := filepath.Join(string(filepath.Separator), "downloads", "Show")
	root, relative, err := resolveSelectedVideoLocation(contentRoot, []qBittorrentFile{{Index: 0}, {Index: 1}, file}, file)
	if err != nil {
		t.Fatal(err)
	}
	if root != contentRoot || relative != file.Name {
		t.Fatalf("location = %q + %q", root, relative)
	}
}

func TestResolveSelectedVideoLocationRejectsMismatch(t *testing.T) {
	file := qBittorrentFile{Index: 0, Name: "Other.mkv"}
	if _, _, err := resolveSelectedVideoLocation("/downloads/Film.mkv", []qBittorrentFile{file}, file); err == nil {
		t.Fatal("mismatched content path unexpectedly accepted")
	}
}
