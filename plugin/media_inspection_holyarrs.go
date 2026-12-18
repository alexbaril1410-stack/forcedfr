package main

import (
	"errors"
	"fmt"
	"os"
	"path"
	"strings"
)

// inspectHolyArrsMediaFile reads bounded file edges from a path returned by
// HolyArrs. Partial reads are attempted only when HolyArrs confirmed that
// first/last piece priority is enabled; otherwise the whole file must finish.
func inspectHolyArrsMediaFile(root, relativeName string, file holyArrsTorrentFile, allowPartial bool, maxBytes int64) (mediaMetadata,int64,error) {
	if file.Size<=0 || maxBytes<=0 || maxBytes>maxPartialReadBytes { return mediaMetadata{},0,fmt.Errorf("invalid HolyArrs file size or read limit") }
	if !allowPartial && file.Progress<0.999999 { return mediaMetadata{},0,errMetadataIncomplete }
	switch strings.ToLower(path.Ext(file.Name)) {
	case ".mkv", ".mka", ".mks", ".webm":
		data,n,err:=readHolyArrsFileEdge(root,relativeName,0,min64(file.Size,maxBytes),false,file.Size)
		if err!=nil { return mediaMetadata{},n,err }
		metadata,err:=parseMatroskaMetadata(data)
		return metadata,n,err
	case ".mp4", ".m4v", ".mov":
		prefix,n,err:=readHolyArrsFileEdge(root,relativeName,0,min64(file.Size,maxBytes),false,file.Size)
		if err!=nil { return mediaMetadata{},n,err }
		metadata,parseErr:=parseMP4Metadata(prefix)
		if parseErr==nil { return metadata,n,nil }
		if !errors.Is(parseErr,errMetadataIncomplete) && !errors.Is(parseErr,errUnsupportedContainer) { return mediaMetadata{},n,parseErr }
		suffix,suffixRead,readErr:=readHolyArrsFileEdge(root,relativeName,file.Size-min64(file.Size,maxBytes),min64(file.Size,maxBytes),true,file.Size)
		if readErr==nil {
			n+=suffixRead
			metadata,parseErr=parseMP4Metadata(suffix)
			if parseErr==nil { return metadata,n,nil }
			if !errors.Is(parseErr,errMetadataIncomplete) && !errors.Is(parseErr,errUnsupportedContainer) { return mediaMetadata{},n,parseErr }
		} else if !errors.Is(readErr,errMediaFileNotReady) { return mediaMetadata{},n,readErr }
		return mediaMetadata{},n,errMetadataIncomplete
	default:
		return mediaMetadata{},0,errUnsupportedContainer
	}
}

func readHolyArrsFileEdge(root,relativeName string,offset,length int64,suffix bool,expectedSize int64) ([]byte,int64,error) {
	if offset<0 || length<=0 || length>maxPartialReadBytes || offset>expectedSize || length>expectedSize-offset { return nil,0,fmt.Errorf("HolyArrs file range is invalid") }
	target,err:=resolveApprovedFile(root,relativeName);if err!=nil { if errors.Is(err,os.ErrNotExist) { return nil,0,fmt.Errorf("%w: partial download file is not present yet: %v",errMediaFileNotReady,err) };return nil,0,err }
	file,err:=os.Open(target);if err!=nil { if errors.Is(err,os.ErrNotExist) { return nil,0,fmt.Errorf("%w: open partial download: %v",errMediaFileNotReady,err) };return nil,0,err };defer file.Close()
	info,err:=file.Stat();if err!=nil { return nil,0,err };if !info.Mode().IsRegular() { return nil,0,fmt.Errorf("download path is not a regular file") }
	if suffix && info.Size()<expectedSize { return nil,0,fmt.Errorf("%w: expected file tail has not been allocated yet",errMediaFileNotReady) }
	if !suffix && info.Size()<=offset { return nil,0,fmt.Errorf("%w: file prefix has not arrived yet",errMediaFileNotReady) }
	if !suffix && length>info.Size()-offset { length=info.Size()-offset }
	data,err:=readFileRange(file,offset,length);if err!=nil { return nil,0,err };return data,int64(len(data)),nil
}

func min64(a,b int64) int64 { if a<b { return a };return b }
