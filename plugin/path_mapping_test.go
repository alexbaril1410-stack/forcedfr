package main

import (
 "path/filepath"
 "testing"
)

func TestDownloadPathResolverMapsContainerPathIntoApprovedVolume(t *testing.T) {
 approved := filepath.Join(string(filepath.Separator), "plugin", "downloads")
 resolver, err := newDownloadPathResolver("/qbt/downloads="+approved, []string{approved})
 if err != nil { t.Fatal(err) }
 got, err := resolver.resolve("/qbt/downloads/Films/Test.mkv")
 if err != nil { t.Fatal(err) }
 want := filepath.Join(approved, "Films", "Test.mkv")
 if got != want { t.Fatalf("mapped path = %q, want %q", got, want) }
}

func TestDownloadPathResolverRejectsTargetsOutsideApprovedVolumes(t *testing.T) {
 approved := filepath.Join(string(filepath.Separator), "plugin", "downloads")
 if _, err := newDownloadPathResolver("/qbt=/etc", []string{approved}); err == nil {
  t.Fatal("expected mapping outside approved folder to be rejected")
 }
 resolver, err := newDownloadPathResolver("", []string{approved})
 if err != nil { t.Fatal(err) }
 if _, err := resolver.resolve("/qbt/downloads/Test.mkv"); err == nil {
  t.Fatal("expected unmapped path to be rejected")
 }
}
