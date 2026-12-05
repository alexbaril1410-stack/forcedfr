package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestReadVerifiedFilePrefix(t *testing.T) {
	root := t.TempDir()
	content := []byte("first verified bytes, then more data")
	if err := os.WriteFile(filepath.Join(root, "movie.mkv"), content, 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := readVerifiedFilePrefix(root, "movie.mkv", 12)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(content[:12]) {
		t.Fatalf("read %q, want %q", got, content[:12])
	}
}

func TestReadVerifiedFilePrefixRejectsUnsafePaths(t *testing.T) {
	root := t.TempDir()
	for _, name := range []string{"/etc/passwd", "../outside", "sub/../movie.mkv"} {
		if _, err := readVerifiedFilePrefix(root, name, 1); err == nil {
			t.Errorf("readVerifiedFilePrefix(%q) unexpectedly succeeded", name)
		}
	}
}

func TestReadVerifiedFilePrefixRejectsMissingShortAndOversizedReads(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "short.mkv"), []byte("abc"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := readVerifiedFilePrefix(root, "missing.mkv", 1); err == nil {
		t.Fatal("missing file unexpectedly succeeded")
	}
	if _, err := readVerifiedFilePrefix(root, "short.mkv", 4); err == nil {
		t.Fatal("read beyond the verified file size unexpectedly succeeded")
	}
	if _, err := readVerifiedFilePrefix(root, "short.mkv", maxPartialReadBytes+1); err == nil {
		t.Fatal("oversized read unexpectedly succeeded")
	}
}

func TestReadVerifiedFilePrefixRejectsSymlinkEscape(t *testing.T) {
	root := t.TempDir()
	outside := filepath.Join(t.TempDir(), "outside.mkv")
	if err := os.WriteFile(outside, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "escape.mkv")); err != nil {
		t.Skipf("symlinks are unavailable: %v", err)
	}
	if _, err := readVerifiedFilePrefix(root, "escape.mkv", 1); err == nil {
		t.Fatal("symlink escape unexpectedly succeeded")
	}
}
