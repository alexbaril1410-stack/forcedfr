package main

import (
	"fmt"
	"path"
	"strings"
)

var videoExtensions = map[string]bool{
	".avi": true, ".flv": true, ".m2ts": true, ".m4v": true,
	".mkv": true, ".mov": true, ".mp4": true, ".mpeg": true,
	".mpg": true, ".mts": true, ".ts": true, ".vob": true,
	".webm": true, ".wmv": true,
}

var nonPrimaryPathParts = map[string]bool{
	"bonus": true, "bonuses": true, "deleted scenes": true,
	"extras": true, "featurettes": true, "interviews": true,
	"sample": true, "samples": true, "screens": true,
	"special features": true, "trailer": true, "trailers": true,
	"behind the scenes": true,
}

var nonPrimaryNameMarkers = []string{
	" sample", ".sample.", "_sample", "-sample",
	" trailer", ".trailer.", "_trailer", "-trailer",
	" preview", ".preview.", "_preview", "-preview",
}

// ErrNoVideoFile means that no supported, non-extra video file was found.
var ErrNoVideoFile = fmt.Errorf("no eligible video file found")

// ErrAmbiguousVideoSelection means that multiple files could plausibly be the
// main media file. The caller must wait for more context rather than guess.
var ErrAmbiguousVideoSelection = fmt.Errorf("multiple plausible main video files")

// selectMainVideoFile selects a single obvious video file. It deliberately
// refuses episode packs and similarly-sized multi-video torrents: selecting
// the wrong file would make any later metadata decision unsafe.
func selectMainVideoFile(files []qBittorrentFile) (qBittorrentFile, error) {
	candidates := make([]qBittorrentFile, 0, len(files))
	for _, file := range files {
		if file.Size <= 0 || !isPrimaryVideoPath(file.Name) {
			continue
		}
		candidates = append(candidates, file)
	}
	if len(candidates) == 0 {
		return qBittorrentFile{}, ErrNoVideoFile
	}
	if len(candidates) == 1 {
		return candidates[0], nil
	}

	largest := candidates[0]
	secondSize := int64(0)
	for _, candidate := range candidates[1:] {
		if candidate.Size > largest.Size {
			secondSize = largest.Size
			largest = candidate
		} else if candidate.Size > secondSize {
			secondSize = candidate.Size
		}
	}
	// Require a clear size lead. A small difference is not enough to
	// distinguish a feature from an episode in a season pack.
	if secondSize == 0 || largest.Size < secondSize+secondSize/2 {
		return qBittorrentFile{}, ErrAmbiguousVideoSelection
	}
	return largest, nil
}

func isPrimaryVideoPath(name string) bool {
	name = strings.TrimSpace(strings.ReplaceAll(name, "\\", "/"))
	if name == "" || strings.HasPrefix(name, "/") {
		return false
	}
	for _, segment := range strings.Split(name, "/") {
		if segment == ".." {
			return false
		}
	}
	clean := path.Clean(name)
	if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") {
		return false
	}
	parts := strings.Split(strings.ToLower(clean), "/")
	for _, part := range parts[:len(parts)-1] {
		if nonPrimaryPathParts[part] {
			return false
		}
	}
	base := parts[len(parts)-1]
	ext := strings.ToLower(path.Ext(base))
	if !videoExtensions[ext] {
		return false
	}
	for _, marker := range nonPrimaryNameMarkers {
		if strings.Contains(" "+base, marker) {
			return false
		}
	}
	return true
}
