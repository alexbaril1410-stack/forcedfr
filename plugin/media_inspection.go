package main

import "fmt"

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
