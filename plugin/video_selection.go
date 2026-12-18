package main

import (
	"fmt"
	"path"
	"strings"
)

var videoExtensions = map[string]bool{
	".avi":true,".flv":true,".m2ts":true,".m4v":true,
	".mkv":true,".mov":true,".mp4":true,".mpeg":true,
	".mpg":true,".mts":true,".ts":true,".vob":true,
	".webm":true,".wmv":true,
}
var nonPrimaryPathParts = map[string]bool{
	"bonus":true,"bonuses":true,"deleted scenes":true,"extras":true,"featurettes":true,
	"interviews":true,"sample":true,"samples":true,"screens":true,"special features":true,
	"trailer":true,"trailers":true,"behind the scenes":true,
}
var nonPrimaryNameMarkers=[]string{" sample",".sample.","_sample","-sample"," trailer",".trailer.","_trailer","-trailer"," preview",".preview.","_preview","-preview"}
var ErrNoVideoFile=fmt.Errorf("no eligible video file found")
var ErrAmbiguousVideoSelection=fmt.Errorf("multiple plausible main video files")

func isPrimaryVideoPath(name string) bool {
	name=strings.TrimSpace(strings.ReplaceAll(name,"\\","/"));if name=="" || strings.HasPrefix(name,"/") { return false }
	for _,segment:=range strings.Split(name,"/") { if segment==".." { return false } }
	clean:=path.Clean(name);if clean=="." || clean==".." || strings.HasPrefix(clean,"../") { return false }
	parts:=strings.Split(strings.ToLower(clean),"/");for _,part:=range parts[:len(parts)-1] { if nonPrimaryPathParts[part] { return false } }
	base:=parts[len(parts)-1];if !videoExtensions[strings.ToLower(path.Ext(base))] { return false }
	for _,marker:=range nonPrimaryNameMarkers { if strings.Contains(" "+base,marker) { return false } };return true
}
