package main

import "testing"

func TestIsPrimaryVideoPathRejectsExtrasAndUnsafePaths(t *testing.T) {
	for _,name:=range []string{"Film.mkv","Film/Film.mp4","Season 1/Episode 1.mkv"} { if !isPrimaryVideoPath(name) { t.Errorf("%q should be eligible",name) } }
	for _,name:=range []string{"Extras/Behind the Scenes.mkv","Film-trailer.mkv","Sample/Film.mkv","../outside.mkv","/absolute/Film.mkv","poster.jpg"} { if isPrimaryVideoPath(name) { t.Errorf("%q should be rejected",name) } }
}

func TestSelectHolyArrsMainVideoRejectsAmbiguousPacks(t *testing.T) {
	files:=[]holyArrsTorrentFile{{Index:0,Name:"Episode 1.mkv",Size:2_000_000_000},{Index:1,Name:"Episode 2.mkv",Size:1_900_000_000}}
	if _,err:=selectHolyArrsMainVideo(files);err!=ErrAmbiguousVideoSelection { t.Fatalf("error=%v, want ambiguous selection",err) }
}

func TestSelectHolyArrsMainVideoChoosesClearlyDominantFile(t *testing.T) {
	files:=[]holyArrsTorrentFile{{Index:0,Name:"Sample.mkv",Size:100_000_000},{Index:1,Name:"Film/Film.mkv",Size:4_000_000_000},{Index:2,Name:"Film/trailer.mp4",Size:200_000_000}}
	got,err:=selectHolyArrsMainVideo(files);if err!=nil { t.Fatal(err) };if got.Index!=1 { t.Fatalf("selected %+v, want file index 1",got) }
}
