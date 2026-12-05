package main

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestInspectMatroskaFileParsesOnlyVerifiedPrefix(t *testing.T) {
	root := t.TempDir()
	track := ebmlElementBytes(0xAE,
		ebmlElementBytes(0x83, []byte{2}),
		ebmlElementBytes(0x86, []byte("A_AAC")),
	)
	tracks := ebmlElementBytes(0x1654AE6B, track)
	segment := append([]byte{0x18, 0x53, 0x80, 0x67, 0xFF}, tracks...)
	data := append(ebmlElementBytes(0x1A45DFA3), segment...)
	if err := os.WriteFile(filepath.Join(root, "film.mkv"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	file := qBittorrentFile{Index: 0, Name: "film.mkv", Size: int64(len(data)), PieceRange: []int{0, 0}}
	properties := qBittorrentTorrentProperties{PieceSize: 4096, TotalSize: 4096, PiecesNum: 1}
	metadata, readBytes, err := inspectMatroskaFile(root, file.Name, []int{2}, file, properties, maxPartialReadBytes)
	if err != nil {
		t.Fatal(err)
	}
	if readBytes != int64(len(data)) || len(metadata.Tracks) != 1 || metadata.Tracks[0].CodecID != "A_AAC" {
		t.Fatalf("readBytes=%d metadata=%+v", readBytes, metadata)
	}
}

func TestInspectMatroskaFileWaitsUntilPiecesAreDownloaded(t *testing.T) {
	root := t.TempDir()
	file := qBittorrentFile{Index: 0, Name: "film.mkv", Size: 4096, PieceRange: []int{0, 0}}
	properties := qBittorrentTorrentProperties{PieceSize: 4096, TotalSize: 4096, PiecesNum: 1}
	_, readBytes, err := inspectMatroskaFile(root, file.Name, []int{1}, file, properties, maxPartialReadBytes)
	if err == nil || readBytes != 0 {
		t.Fatalf("readBytes=%d error=%v, want wait without reading", readBytes, err)
	}
}


func TestInspectMP4FileFindsMoovAtEndUsingVerifiedSuffix(t *testing.T) {
	root := t.TempDir()
	videoEntry := mp4BoxBytes("avc1", make([]byte, 78))
	moov := mp4BoxBytes("moov", mp4TrackBytes("vide", "eng", videoEntry))
	data := append(mp4BoxBytes("ftyp", []byte("isom")), make([]byte, 180)...)
	data = append(data, moov...)
	if len(data) > 512 {
		t.Fatalf("test MP4 unexpectedly large: %d", len(data))
	}
	if err := os.WriteFile(filepath.Join(root, "film.mp4"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	file := qBittorrentFile{Index: 0, Name: "film.mp4", Size: int64(len(data)), PieceRange: []int{0, 0}}
	properties := qBittorrentTorrentProperties{PieceSize: 512, TotalSize: 512, PiecesNum: 1}
	metadata, readBytes, err := inspectMP4File(root, file.Name, []int{2}, file, properties, 0, 220)
	if err != nil {
		t.Fatal(err)
	}
	if len(metadata.Tracks) != 1 || metadata.Tracks[0].Type != 1 {
		t.Fatalf("metadata = %+v", metadata)
	}
	if readBytes < 220 {
		t.Fatalf("readBytes = %d, want prefix and suffix reads", readBytes)
	}
}


func TestInspectMediaFileDispatchesByContainerExtension(t *testing.T) {
	root := t.TempDir()
	track := ebmlElementBytes(0xAE,
		ebmlElementBytes(0x83, []byte{2}),
		ebmlElementBytes(0x86, []byte("A_AAC")),
	)
	tracks := ebmlElementBytes(0x1654AE6B, track)
	segment := append([]byte{0x18, 0x53, 0x80, 0x67, 0xFF}, tracks...)
	data := append(ebmlElementBytes(0x1A45DFA3), segment...)
	if err := os.WriteFile(filepath.Join(root, "film.mkv"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	file := qBittorrentFile{Index: 0, Name: "film.mkv", Size: int64(len(data)), PieceRange: []int{0, 0}}
	properties := qBittorrentTorrentProperties{PieceSize: 4096, TotalSize: 4096, PiecesNum: 1}
	metadata, _, err := inspectMediaFile(root, file.Name, []int{2}, []qBittorrentFile{file}, file, properties, maxPartialReadBytes)
	if err != nil {
		t.Fatal(err)
	}
	if metadata.Container != "matroska" {
		t.Fatalf("container = %q, want matroska", metadata.Container)
	}
}

func TestInspectMediaFileRejectsUnsupportedExtension(t *testing.T) {
	_, _, err := inspectMediaFile("", "movie.avi", nil, nil, qBittorrentFile{Name: "movie.avi"}, qBittorrentTorrentProperties{}, maxPartialReadBytes)
	if !errors.Is(err, errUnsupportedContainer) {
		t.Fatalf("error = %v, want errUnsupportedContainer", err)
	}
}
