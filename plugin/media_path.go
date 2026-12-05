package main

import (
	"fmt"
	"path/filepath"
	"strings"
)

// resolveSelectedVideoLocation translates qBittorrent's content_path into an
// approved root plus a relative file name. For single-file torrents,
// content_path is the absolute file path; for multi-file torrents it is the
// content root.
func resolveSelectedVideoLocation(resolvedContentPath string, files []qBittorrentFile, selected qBittorrentFile) (string, string, error) {
	if !filepath.IsAbs(resolvedContentPath) || len(files) == 0 {
		return "", "", fmt.Errorf("qBittorrent content location is incomplete")
	}
	if len(files) == 1 {
		base := filepath.Base(resolvedContentPath)
		if base == "." || base == string(filepath.Separator) || !strings.EqualFold(base, filepath.Base(selected.Name)) {
			return "", "", fmt.Errorf("single-file content path does not match the selected video")
		}
		return filepath.Dir(resolvedContentPath), base, nil
	}
	return resolvedContentPath, selected.Name, nil
}
