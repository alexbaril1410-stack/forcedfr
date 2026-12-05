package main

import (
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
)

const maxPartialReadBytes int64 = 32 << 20

// readVerifiedFilePrefix reads only a prefix whose length has already been
// proven available by qBittorrent's piece-state information. It resolves
// symlinks before opening and refuses paths that escape the approved root.
func readVerifiedFilePrefix(approvedRoot, relativeName string, verifiedBytes int64) ([]byte, error) {
	if verifiedBytes <= 0 || verifiedBytes > maxPartialReadBytes {
		return nil, fmt.Errorf("verified prefix length is outside the allowed range")
	}
	if strings.TrimSpace(approvedRoot) == "" {
		return nil, fmt.Errorf("approved download root is empty")
	}

	relativeName = strings.TrimSpace(strings.ReplaceAll(relativeName, "\\", "/"))
	if relativeName == "" || strings.HasPrefix(relativeName, "/") {
		return nil, fmt.Errorf("torrent file path is not relative")
	}
	for _, segment := range strings.Split(relativeName, "/") {
		if segment == ".." {
			return nil, fmt.Errorf("torrent file path contains traversal")
		}
	}
	clean := path.Clean(relativeName)
	if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") {
		return nil, fmt.Errorf("torrent file path is not safe")
	}

	root, err := filepath.Abs(filepath.Clean(approvedRoot))
	if err != nil {
		return nil, fmt.Errorf("resolve approved download root: %w", err)
	}
	resolvedRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		return nil, fmt.Errorf("resolve approved download root: %w", err)
	}
	target := filepath.Join(resolvedRoot, filepath.FromSlash(clean))
	resolvedTarget, err := filepath.EvalSymlinks(target)
	if err != nil {
		return nil, fmt.Errorf("resolve downloaded file: %w", err)
	}
	rel, err := filepath.Rel(resolvedRoot, resolvedTarget)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return nil, fmt.Errorf("downloaded file resolves outside the approved volume")
	}

	file, err := os.Open(resolvedTarget)
	if err != nil {
		return nil, fmt.Errorf("open downloaded file: %w", err)
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("inspect downloaded file: %w", err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("downloaded path is not a regular file")
	}
	if info.Size() < verifiedBytes {
		return nil, fmt.Errorf("downloaded file is shorter than the verified piece prefix")
	}

	data := make([]byte, int(verifiedBytes))
	if _, err := io.ReadFull(io.NewSectionReader(file, 0, verifiedBytes), data); err != nil {
		return nil, fmt.Errorf("read verified file prefix: %w", err)
	}
	return data, nil
}
