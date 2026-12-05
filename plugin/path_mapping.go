package main

import (
 "fmt"
 "path/filepath"
 "strings"
)

type pathMapping struct {
 SourceRoot string
 TargetRoot string
}

type downloadPathResolver struct {
 mappings []pathMapping
 approved []string
}

func pathIsWithin(path, root string) bool {
 absPath, err := filepath.Abs(filepath.Clean(path))
 if err != nil { return false }
 absRoot, err := filepath.Abs(filepath.Clean(root))
 if err != nil { return false }
 rel, err := filepath.Rel(absRoot, absPath)
 if err != nil || rel == ".." { return false }
 return !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

func newDownloadPathResolver(raw string, approved []string) (*downloadPathResolver, error) {
 resolver := &downloadPathResolver{approved: append([]string(nil), approved...)}
 for i, line := range strings.Split(raw, "\n") {
  line = strings.TrimSpace(line)
  if line == "" || strings.HasPrefix(line, "#") { continue }
  source, target, ok := strings.Cut(line, "=")
  if !ok { return nil, fmt.Errorf("path mapping line %d must use source=target", i+1) }
  source, target = filepath.Clean(strings.TrimSpace(source)), filepath.Clean(strings.TrimSpace(target))
  if !filepath.IsAbs(source) || !filepath.IsAbs(target) || source == string(filepath.Separator) || target == string(filepath.Separator) {
   return nil, fmt.Errorf("path mapping line %d must use absolute non-root paths", i+1)
  }
  allowed := false
  for _, root := range approved {
   if pathIsWithin(target, root) { allowed = true; break }
  }
  if !allowed { return nil, fmt.Errorf("path mapping target on line %d is outside approved download folders", i+1) }
  resolver.mappings = append(resolver.mappings, pathMapping{SourceRoot: source, TargetRoot: target})
 }
 return resolver, nil
}

func (r *downloadPathResolver) resolve(qbitPath string) (string, error) {
 if r == nil { return "", fmt.Errorf("download path resolver is not configured") }
 if strings.TrimSpace(qbitPath) == "" || !filepath.IsAbs(qbitPath) {
  return "", fmt.Errorf("qBittorrent returned an empty or non-absolute content path")
 }
 clean := filepath.Clean(qbitPath)
 best := -1
 mapped := ""
 for _, mapping := range r.mappings {
  if !pathIsWithin(clean, mapping.SourceRoot) { continue }
  rel, err := filepath.Rel(mapping.SourceRoot, clean)
  if err != nil { continue }
  score := len(mapping.SourceRoot)
  if score > best {
   best = score
   mapped = filepath.Join(mapping.TargetRoot, rel)
  }
 }
 if best < 0 {
  for _, root := range r.approved {
   if pathIsWithin(clean, root) { mapped = clean; best = 0; break }
  }
 }
 if best < 0 { return "", fmt.Errorf("qBittorrent content path is outside approved folders and has no path mapping") }
 for _, root := range r.approved {
  if pathIsWithin(mapped, root) { return mapped, nil }
 }
 return "", fmt.Errorf("mapped content path is outside approved download folders")
}
