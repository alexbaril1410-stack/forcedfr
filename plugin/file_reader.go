package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
)

const maxPartialReadBytes int64 = 32 << 20

var errMediaFileNotReady = errors.New("media file bytes are not ready")

func readVerifiedFilePrefix(approvedRoot, relativeName string, verifiedBytes int64) ([]byte, error) {
	return readVerifiedFileRange(approvedRoot, relativeName, 0, verifiedBytes)
}

func readVerifiedFileSuffix(approvedRoot, relativeName string, verifiedBytes int64) ([]byte, error) {
	target, err := resolveApprovedFile(approvedRoot, relativeName)
	if err != nil {
		return nil, err
	}
	file, err := os.Open(target)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: open downloaded file: %v", errMediaFileNotReady, err)
		}
		return nil, fmt.Errorf("open downloaded file: %w", err)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("inspect downloaded file: %w", err)
	}
	if !info.Mode().IsRegular() || verifiedBytes <= 0 || verifiedBytes > maxPartialReadBytes {
		return nil, fmt.Errorf("downloaded path is not a regular file or suffix length is invalid")
	}
	if info.Size() < verifiedBytes {
		return nil, fmt.Errorf("%w: file is shorter than the verified suffix", errMediaFileNotReady)
	}
	return readFileRange(file, info.Size()-verifiedBytes, verifiedBytes)
}

func readVerifiedFileRange(approvedRoot, relativeName string, offset, length int64) ([]byte, error) {
	if offset < 0 || length <= 0 || length > maxPartialReadBytes {
		return nil, fmt.Errorf("verified file range is outside the allowed range")
	}
	target, err := resolveApprovedFile(approvedRoot, relativeName)
	if err != nil {
		return nil, err
	}
	file, err := os.Open(target)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: open downloaded file: %v", errMediaFileNotReady, err)
		}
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
	if offset > info.Size() || length > info.Size()-offset {
		return nil, fmt.Errorf("%w: file does not contain the verified byte range", errMediaFileNotReady)
	}
	return readFileRange(file, offset, length)
}

func readFileRange(file *os.File, offset, length int64) ([]byte, error) {
	data := make([]byte, int(length))
	if _, err := io.ReadFull(io.NewSectionReader(file, offset, length), data); err != nil {
		return nil, fmt.Errorf("%w: read verified file range: %v", errMediaFileNotReady, err)
	}
	return data, nil
}

func resolveApprovedFile(approvedRoot, relativeName string) (string, error) {
	if strings.TrimSpace(approvedRoot) == "" {
		return "", fmt.Errorf("approved download root is empty")
	}
	relativeName = strings.TrimSpace(strings.ReplaceAll(relativeName, "\\", "/"))
	if relativeName == "" || strings.HasPrefix(relativeName, "/") {
		return "", fmt.Errorf("torrent file path is not relative")
	}
	for _, segment := range strings.Split(relativeName, "/") {
		if segment == ".." {
			return "", fmt.Errorf("torrent file path contains traversal")
		}
	}
	clean := path.Clean(relativeName)
	if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") {
		return "", fmt.Errorf("torrent file path is not safe")
	}
	root, err := filepath.Abs(filepath.Clean(approvedRoot))
	if err != nil {
		return "", fmt.Errorf("resolve approved download root: %w", err)
	}
	resolvedRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("%w: resolve approved download root: %v", errMediaFileNotReady, err)
		}
		return "", fmt.Errorf("resolve approved download root: %w", err)
	}
	target := filepath.Join(resolvedRoot, filepath.FromSlash(clean))
	resolvedTarget, err := filepath.EvalSymlinks(target)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("%w: resolve downloaded file: %v", errMediaFileNotReady, err)
		}
		return "", fmt.Errorf("resolve downloaded file: %w", err)
	}
	rel, err := filepath.Rel(resolvedRoot, resolvedTarget)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("downloaded file resolves outside the approved volume")
	}
	return resolvedTarget, nil
}
