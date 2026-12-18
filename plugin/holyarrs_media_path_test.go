package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestResolveHolyArrsMediaPathRequiresApprovedRoot(t *testing.T) {
	base:=t.TempDir();root:=filepath.Join(base,"downloads");outside:=filepath.Join(base,"other")
	if err:=os.Mkdir(root,0o700);err!=nil { t.Fatal(err) };if err:=os.Mkdir(outside,0o700);err!=nil { t.Fatal(err) }
	gotRoot,gotRel,err:=resolveHolyArrsMediaPath(filepath.Join(root,"Film"),"Film.mkv",[]string{root})
	if err!=nil { t.Fatal(err) };if gotRoot!=root || gotRel!="Film/Film.mkv" { t.Fatalf("root=%q rel=%q",gotRoot,gotRel) }
	if _,_,err:=resolveHolyArrsMediaPath(filepath.Join(outside,"Film"),"Film.mkv",[]string{root});err==nil { t.Fatal("path outside approved root accepted") }
}

func TestResolveHolyArrsMediaPathRejectsTraversal(t *testing.T) {
	root:=t.TempDir()
	if _,_,err:=resolveHolyArrsMediaPath(root,"../secret.mkv",[]string{root});err==nil { t.Fatal("traversal accepted") }
	if _,_,err:=resolveHolyArrsMediaPath("relative/path","Film.mkv",[]string{root});err==nil { t.Fatal("relative save path accepted") }
}

func TestResolveHolyArrsMediaPathAllowsApprovedFileBelowSavePathParent(t *testing.T) {
	base:=t.TempDir();root:=filepath.Join(base,"downloads");if err:=os.Mkdir(root,0o700);err!=nil { t.Fatal(err) }
	gotRoot,gotRel,err:=resolveHolyArrsMediaPath(base,"downloads/Film.mkv",[]string{root});if err!=nil { t.Fatal(err) };if gotRoot!=root || gotRel!="Film.mkv" { t.Fatalf("root=%q rel=%q",gotRoot,gotRel) }
}
