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

// availableFilePrefixBytes returns a conservative upper bound for a contiguous
// readable prefix. The first file piece may begin before the file's first byte,
// so all but at most pieceSize-1 bytes of the downloaded piece span are trusted.
// A short final torrent piece is accounted for using totalSize.
func availableFilePrefixBytes(states []int, file qBittorrentFile, pieceSize, totalSize, maxBytes int64) int64 {
	if len(file.PieceRange) != 2 || pieceSize <= 0 || totalSize <= 0 || maxBytes <= 0 || file.Size <= 0 {
		return 0
	}
	start, end := file.PieceRange[0], file.PieceRange[1]
	if start < 0 || end < start || end >= len(states) {
		return 0
	}
	expectedPieces := 1 + (totalSize-1)/pieceSize
	if expectedPieces != int64(len(states)) {
		return 0
	}
	contiguous := 0
	for i := start; i <= end; i++ {
		if states[i] != 2 {
			break
		}
		contiguous++
	}
	if contiguous == 0 {
		return 0
	}
	span := int64(contiguous) * pieceSize
	if start+contiguous-1 == len(states)-1 {
		lastPieceSize := totalSize - int64(len(states)-1)*pieceSize
		if lastPieceSize <= 0 || lastPieceSize > pieceSize {
			return 0
		}
		span -= pieceSize - lastPieceSize
	}
	guaranteed := span - (pieceSize - 1)
	if file.Index == 0 && start == 0 {
		// qBittorrent file index zero begins at torrent byte offset zero.
		guaranteed = span
	}
	if guaranteed <= 0 {
		return 0
	}
	if guaranteed > file.Size {
		guaranteed = file.Size
	}
	if guaranteed > maxBytes {
		guaranteed = maxBytes
	}
	return guaranteed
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


// availableFileSuffixBytes returns a conservative contiguous suffix length
// from the file's final pieces. lastFileIndex is the highest qBittorrent file
// index in the torrent; only that file has a known end offset.
func availableFileSuffixBytes(states []int, file qBittorrentFile, pieceSize, totalSize, maxBytes int64, lastFileIndex int) int64 {
	if len(file.PieceRange) != 2 || pieceSize <= 0 || totalSize <= 0 || maxBytes <= 0 || file.Size <= 0 {
		return 0
	}
	start, end := file.PieceRange[0], file.PieceRange[1]
	if start < 0 || end < start || end >= len(states) {
		return 0
	}
	expectedPieces := 1 + (totalSize-1)/pieceSize
	if expectedPieces != int64(len(states)) {
		return 0
	}
	contiguous := 0
	for i := end; i >= start; i-- {
		if states[i] != 2 {
			break
		}
		contiguous++
	}
	if contiguous == 0 {
		return 0
	}
	span := int64(contiguous) * pieceSize
	if end == len(states)-1 {
		lastPieceSize := totalSize - int64(len(states)-1)*pieceSize
		if lastPieceSize <= 0 || lastPieceSize > pieceSize {
			return 0
		}
		span -= pieceSize - lastPieceSize
	}
	guaranteed := span - (pieceSize - 1)
	if file.Index == lastFileIndex && end == len(states)-1 {
		// The last torrent file ends at total_size only when it also touches the final piece.
		guaranteed = span
	}
	if guaranteed <= 0 {
		return 0
	}
	if guaranteed > file.Size {
		guaranteed = file.Size
	}
	if guaranteed > maxBytes {
		guaranteed = maxBytes
	}
	return guaranteed
}
