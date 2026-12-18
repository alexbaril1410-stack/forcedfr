package main

import (
	"fmt"
	"path/filepath"
	"strings"
)

// resolveHolyArrsMediaPath maps the downloader's save_path and file name to
// one explicitly approved plugin folder. No basename guessing or remapping is allowed.
func resolveHolyArrsMediaPath(savePath,fileName string,approvedRoots []string) (string,string,error) {
	if !filepath.IsAbs(savePath) { return "","",fmt.Errorf("HolyArrs returned a non-absolute download save path") }
	if strings.TrimSpace(fileName)=="" || filepath.IsAbs(fileName) { return "","",fmt.Errorf("HolyArrs returned an invalid torrent file name") }
	cleanSave,err:=filepath.Abs(filepath.Clean(savePath));if err!=nil { return "","",err }
	for _,candidate:=range approvedRoots {
		root,err:=filepath.Abs(filepath.Clean(candidate));if err!=nil { continue }
		rel,err:=filepath.Rel(root,cleanSave);if err!=nil || rel==".." || strings.HasPrefix(rel,".."+string(filepath.Separator)) { continue }
		combined:=filepath.Clean(filepath.Join(rel,filepath.FromSlash(strings.ReplaceAll(fileName,"\\","/"))))
		if combined=="." || combined==".." || strings.HasPrefix(combined,".."+string(filepath.Separator)) || filepath.IsAbs(combined) { continue }
		return root,filepath.ToSlash(combined),nil
	}
	return "","",fmt.Errorf("HolyArrs download path is outside every approved plugin folder")
}
