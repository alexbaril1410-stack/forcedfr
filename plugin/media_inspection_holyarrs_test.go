package main

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestInspectHolyArrsMediaFileReadsPartialMatroskaFromApprovedFolder(t *testing.T) {
	root:=t.TempDir()
	track:=ebmlElementBytes(0xAE,ebmlElementBytes(0x83,[]byte{17}),ebmlElementBytes(0x86,[]byte("S_TEXT/UTF8")),ebmlElementBytes(0x22B59C,[]byte("fra")),ebmlElementBytes(0x55AA,[]byte{1}))
	tracks:=ebmlElementBytes(0x1654AE6B,track)
	segment:=append([]byte{0x18,0x53,0x80,0x67,0xFF},tracks...)
	data:=append(ebmlElementBytes(0x1A45DFA3),segment...)
	if err:=os.WriteFile(filepath.Join(root,"film.mkv"),data,0o600);err!=nil { t.Fatal(err) }
	file:=holyArrsTorrentFile{Index:0,Name:"film.mkv",Size:int64(len(data)+100),Progress:0.2}
	metadata,n,err:=inspectHolyArrsMediaFile(root,"film.mkv",file,true,maxPartialReadBytes)
	if err!=nil { t.Fatal(err) }
	if n!=int64(len(data)) || len(metadata.Tracks)!=1 || metadata.Tracks[0].Type!=17 || !metadata.Tracks[0].Forced { t.Fatalf("read=%d metadata=%+v",n,metadata) }
}

func TestInspectHolyArrsMediaFileWaitsWithoutPieceOrderUntilComplete(t *testing.T) {
	root:=t.TempDir()
	if err:=os.WriteFile(filepath.Join(root,"film.mkv"),[]byte("partial"),0o600);err!=nil { t.Fatal(err) }
	file:=holyArrsTorrentFile{Name:"film.mkv",Size:100,Progress:0.07}
	_,n,err:=inspectHolyArrsMediaFile(root,"film.mkv",file,false,maxPartialReadBytes)
	if !errors.Is(err,errMetadataIncomplete) || n!=0 { t.Fatalf("read=%d error=%v",n,err) }
}

func TestInspectHolyArrsMP4ReadsSuffixWhenMoovIsAtEnd(t *testing.T) {
	root:=t.TempDir()
	videoEntry:=mp4BoxBytes("avc1",make([]byte,78))
	moov:=mp4BoxBytes("moov",mp4TrackBytes("vide","eng",videoEntry))
	data:=append(mp4BoxBytes("ftyp",[]byte("isom")),make([]byte,180)...);data=append(data,moov...)
	if err:=os.WriteFile(filepath.Join(root,"film.mp4"),data,0o600);err!=nil { t.Fatal(err) }
	file:=holyArrsTorrentFile{Name:"film.mp4",Size:int64(len(data)),Progress:0.8}
	metadata,n,err:=inspectHolyArrsMediaFile(root,"film.mp4",file,true,220)
	if err!=nil { t.Fatal(err) }
	if n<220 || len(metadata.Tracks)!=1 || metadata.Tracks[0].Type!=1 { t.Fatalf("read=%d metadata=%+v",n,metadata) }
}

func TestInspectHolyArrsMediaFileWaitsForFileCreation(t *testing.T) {
	root:=t.TempDir();file:=holyArrsTorrentFile{Name:"not-yet-created.mkv",Size:100,Progress:0.1}
	_,_,err:=inspectHolyArrsMediaFile(root,file.Name,file,true,maxPartialReadBytes)
	if !errors.Is(err,errMediaFileNotReady) { t.Fatalf("error=%v, want errMediaFileNotReady",err) }
}
