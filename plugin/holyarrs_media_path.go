package main

import (
	"fmt"
	"path/filepath"
	"strings"
)

// resolveHolyArrsMediaPath combines the downloader save_path and torrent-relative
// file name, then proves the resulting file is inside one approved plugin folder.
// The save_path itself may be a parent of the approved folder; only the final
// file path must be confined to the approved boundary.
func resolveHolyArrsMediaPath(savePath,fileName string,approvedRoots []string) (string,string,error) {
	if !filepath.IsAbs(savePath) { return "","",fmt.Errorf("HolyArrs returned a non-absolute download save path") }
	if strings.TrimSpace(fileName)=="" || filepath.IsAbs(fileName) { return "","",fmt.Errorf("HolyArrs returned an invalid torrent file name") }
	cleanSave,err:=filepath.Abs(filepath.Clean(savePath));if err!=nil { return "","",err }
	cleanName:=filepath.Clean(filepath.FromSlash(strings.ReplaceAll(fileName,"\\","/")))
	if cleanName=="." || cleanName==".." || filepath.IsAbs(cleanName) { return "","",fmt.Errorf("HolyArrs returned an invalid relative torrent file name") }
	fullPath:=filepath.Clean(filepath.Join(cleanSave,cleanName))
	for _,candidate:=range approvedRoots {
		root,err:=filepath.Abs(filepath.Clean(candidate));if err!=nil { continue }
		rel,err:=filepath.Rel(root,fullPath);if err!=nil || rel=="." || rel==".." || strings.HasPrefix(rel,".."+string(filepath.Separator)) || filepath.IsAbs(rel) { continue }
		return root,filepath.ToSlash(rel),nil
	}
	return "","",fmt.Errorf("HolyArrs file path is outside every approved plugin folder")
}
