package main

import (
	"errors"
	"fmt"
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
