package main

import (
	"errors"
	"fmt"
	"path"
	"strings"
)

// inspectMatroskaFile reads no more than the prefix proven complete by the
// qBittorrent piece map, then parses only container metadata from that prefix.
func inspectMatroskaFile(root, relativePath string, states []int, file qBittorrentFile, properties qBittorrentTorrentProperties, maxBytes int64) (mediaMetadata, int64, error) {
	available := availableFilePrefixBytes(states, file, properties.PieceSize, properties.TotalSize, maxBytes)
	if available <= 0 {
		return mediaMetadata{}, 0, errMetadataIncomplete
	}
	data, err := readVerifiedFilePrefix(root, relativePath, available)
	if err != nil {
		return mediaMetadata{}, available, fmt.Errorf("read verified media prefix: %w", err)
	}
	metadata, err := parseMatroskaMetadata(data)
	if err != nil {
		return mediaMetadata{}, available, err
	}
	return metadata, available, nil
}

// inspectMP4File checks both the beginning and the end of the file. This
// supports fast-start MP4 files and files whose moov box is placed at the end.
func inspectMP4File(root, relativePath string, states []int, file qBittorrentFile, properties qBittorrentTorrentProperties, lastFileIndex int, maxBytes int64) (mediaMetadata, int64, error) {
	var totalRead int64
	prefixBytes := availableFilePrefixBytes(states, file, properties.PieceSize, properties.TotalSize, maxBytes)
	if prefixBytes > 0 {
		data, err := readVerifiedFilePrefix(root, relativePath, prefixBytes)
		if err != nil {
			return mediaMetadata{}, totalRead, fmt.Errorf("read verified MP4 prefix: %w", err)
		}
		totalRead += int64(len(data))
		metadata, parseErr := parseMP4Metadata(data)
		if parseErr == nil {
			return metadata, totalRead, nil
		}
		if !errors.Is(parseErr, errMetadataIncomplete) && !errors.Is(parseErr, errUnsupportedContainer) {
			return mediaMetadata{}, totalRead, parseErr
		}
	}

	suffixBytes := availableFileSuffixBytes(states, file, properties.PieceSize, properties.TotalSize, maxBytes, lastFileIndex)
	if suffixBytes > 0 {
		data, err := readVerifiedFileSuffix(root, relativePath, suffixBytes)
		if err != nil {
			return mediaMetadata{}, totalRead, fmt.Errorf("read verified MP4 suffix: %w", err)
		}
		totalRead += int64(len(data))
		metadata, parseErr := parseMP4Metadata(data)
		if parseErr == nil {
			return metadata, totalRead, nil
		}
		if !errors.Is(parseErr, errMetadataIncomplete) && !errors.Is(parseErr, errUnsupportedContainer) {
			return mediaMetadata{}, totalRead, parseErr
		}
	}
	return mediaMetadata{}, totalRead, errMetadataIncomplete
}


// inspectMediaFile dispatches to the supported container parser and supplies
// the last file index needed to validate a torrent's final byte boundary.
func inspectMediaFile(root, relativePath string, states []int, files []qBittorrentFile, selected qBittorrentFile, properties qBittorrentTorrentProperties, maxBytes int64) (mediaMetadata, int64, error) {
	lastFileIndex := -1
	for _, file := range files {
		if file.Index > lastFileIndex {
			lastFileIndex = file.Index
		}
	}
	switch strings.ToLower(path.Ext(selected.Name)) {
	case ".mkv", ".mka", ".mks", ".webm":
		return inspectMatroskaFile(root, relativePath, states, selected, properties, maxBytes)
	case ".mp4", ".m4v", ".mov":
		return inspectMP4File(root, relativePath, states, selected, properties, lastFileIndex, maxBytes)
	default:
		return mediaMetadata{}, 0, errUnsupportedContainer
	}
}
