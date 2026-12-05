package main

import (
	"errors"
	"testing"
)

func TestSelectMainVideoFileIgnoresNonVideoAndExtras(t *testing.T) {
	files := []qBittorrentFile{
		{Index: 0, Name: "Film/Film.mkv", Size: 8_000_000_000},
		{Index: 1, Name: "Film/sample.mkv", Size: 50_000_000},
		{Index: 2, Name: "Film/Extras/Interview.mp4", Size: 900_000_000},
		{Index: 3, Name: "Film/subtitles.srt", Size: 2_000_000},
	}
	got, err := selectMainVideoFile(files)
	if err != nil {
		t.Fatalf("selectMainVideoFile() error = %v", err)
	}
	if got.Index != 0 {
		t.Fatalf("selected file index = %d, want 0", got.Index)
	}
}

func TestSelectMainVideoFileSingleEpisode(t *testing.T) {
	want := qBittorrentFile{Index: 3, Name: "Show/Season 1/Episode 01.mkv", Size: 700_000_000}
	got, err := selectMainVideoFile([]qBittorrentFile{want, {Name: "Show/Season 1/subs.srt", Size: 10_000}})
	if err != nil {
		t.Fatalf("selectMainVideoFile() error = %v", err)
	}
	if got.Index != want.Index {
		t.Fatalf("selected index = %d, want %d", got.Index, want.Index)
	}
}

func TestSelectMainVideoFileRefusesAmbiguousPack(t *testing.T) {
	files := []qBittorrentFile{
		{Index: 0, Name: "Show.S01E01.mkv", Size: 1_000_000_000},
		{Index: 1, Name: "Show.S01E02.mkv", Size: 950_000_000},
	}
	_, err := selectMainVideoFile(files)
	if !errors.Is(err, ErrAmbiguousVideoSelection) {
		t.Fatalf("error = %v, want ErrAmbiguousVideoSelection", err)
	}
}

func TestSelectMainVideoFileUsesClearSizeLead(t *testing.T) {
	files := []qBittorrentFile{
		{Index: 0, Name: "Film.mkv", Size: 5_000_000_000},
		{Index: 1, Name: "Film-trailer.mp4", Size: 1_000_000_000},
		{Index: 2, Name: "Other.mkv", Size: 2_000_000_000},
	}
	got, err := selectMainVideoFile(files)
	if err != nil {
		t.Fatalf("selectMainVideoFile() error = %v", err)
	}
	if got.Index != 0 {
		t.Fatalf("selected index = %d, want 0", got.Index)
	}
}

func TestIsPrimaryVideoPathRejectsUnsafeAndExtraPaths(t *testing.T) {
	for _, name := range []string{
		"", "/downloads/Film.mkv", "../Film.mkv", "Film/../sample.mkv", "folder/../Film.mkv",
		"Film/Extras/bonus.mkv", "Film/sample.mkv", "Film-trailer.mp4",
		"Film/subtitle.srt",
	} {
		if isPrimaryVideoPath(name) {
			t.Errorf("isPrimaryVideoPath(%q) = true, want false", name)
		}
	}
	for _, name := range []string{"Film.mkv", "Show/Season 1/Episode 01.MKV"} {
		if !isPrimaryVideoPath(name) {
			t.Errorf("isPrimaryVideoPath(%q) = false, want true", name)
		}
	}
}

func TestSelectMainVideoFileNoCandidate(t *testing.T) {
	_, err := selectMainVideoFile([]qBittorrentFile{{Name: "readme.txt", Size: 100}})
	if !errors.Is(err, ErrNoVideoFile) {
		t.Fatalf("error = %v, want ErrNoVideoFile", err)
	}
}
