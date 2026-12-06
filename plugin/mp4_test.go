package main

import (
	"encoding/binary"
	"errors"
	"testing"
)

func TestParseMP4MetadataExtractsVideoAudioAndForcedSubtitle(t *testing.T) {
	videoEntryPayload := make([]byte, 78)
	binary.BigEndian.PutUint16(videoEntryPayload[24:26], 1920)
	binary.BigEndian.PutUint16(videoEntryPayload[26:28], 1080)
	videoEntryPayload = append(videoEntryPayload, mp4BoxBytes("colr", append([]byte("nclx"), 0, 9, 0, 16, 0, 9, 0x80))...)
	videoEntryPayload = append(videoEntryPayload, mp4BoxBytes("dvcC", []byte{1, 2})...)
	videoEntry := mp4BoxBytes("hvc1", videoEntryPayload)

	audioEntryPayload := make([]byte, 28)
	binary.BigEndian.PutUint16(audioEntryPayload[16:18], 2)
	binary.BigEndian.PutUint32(audioEntryPayload[24:28], 48000<<16)
	audioEntry := mp4BoxBytes("mp4a", audioEntryPayload)

	subtitleEntry := mp4BoxBytes("tx3g", make([]byte, 32))
	trackVideo := mp4TrackBytes("vide", "fra", videoEntry)
	trackAudio := mp4TrackBytes("soun", "eng", audioEntry)
	trackSubtitle := mp4TrackBytesWithExtra("sbtl", "fra", subtitleEntry, mp4BoxBytes("udta", []byte("forced-subtitle")))
	mvhd := make([]byte, 20)
	binary.BigEndian.PutUint32(mvhd[12:16], 1000)
	binary.BigEndian.PutUint32(mvhd[16:20], 120000)
	moovPayload := append(mp4BoxBytes("mvhd", mvhd), append(append(trackVideo, trackAudio...), trackSubtitle...)...)
	moov := mp4BoxBytes("moov", moovPayload)
	data := append(mp4BoxBytes("ftyp", []byte("isom")), moov...)

	got, err := parseMP4Metadata(data)
	if err != nil {
		t.Fatalf("parseMP4Metadata() error = %v", err)
	}
	if got.Container != "mp4" || len(got.Tracks) != 3 || got.DurationSeconds != 120 {
		t.Fatalf("metadata = %+v", got)
	}
	if got.Tracks[0].Type != 1 || got.Tracks[0].CodecID != "hvc1" || got.Tracks[0].Width != 1920 || got.Tracks[0].Height != 1080 || got.Tracks[0].TransferCharacteristics != 16 || !got.Tracks[0].DolbyVision {
		t.Fatalf("video track = %+v", got.Tracks[0])
	}
	if got.Tracks[1].Type != 2 || got.Tracks[1].Channels != 2 || got.Tracks[1].SampleRate != 48000 || got.Tracks[1].Language != "eng" {
		t.Fatalf("audio track = %+v", got.Tracks[1])
	}
	if got.Tracks[2].Type != 17 || got.Tracks[2].Language != "fra" || !got.Tracks[2].Forced || !got.Tracks[2].ForcedKnown {
		t.Fatalf("subtitle track = %+v", got.Tracks[2])
	}
}

func TestParseMP4MetadataFindsMoovInSuffix(t *testing.T) {
	videoEntry := mp4BoxBytes("avc1", make([]byte, 78))
	moov := mp4BoxBytes("moov", mp4TrackBytes("vide", "eng", videoEntry))
	suffix := append([]byte("unrelated mdat bytes"), moov...)
	got, err := parseMP4Metadata(suffix)
	if err != nil {
		t.Fatalf("parseMP4Metadata() error = %v", err)
	}
	if len(got.Tracks) != 1 || got.Tracks[0].Type != 1 {
		t.Fatalf("metadata = %+v", got)
	}
}

func TestParseMP4MetadataWaitsForCompleteMoov(t *testing.T) {
	moov := mp4BoxBytes("moov", mp4TrackBytes("vide", "eng", mp4BoxBytes("avc1", make([]byte, 78))))
	_, err := parseMP4Metadata(moov[:len(moov)-2])
	if !errors.Is(err, errMetadataIncomplete) {
		t.Fatalf("error = %v, want errMetadataIncomplete", err)
	}
}

func mp4BoxBytes(kind string, payload []byte) []byte {
	out := make([]byte, 8, 8+len(payload))
	binary.BigEndian.PutUint32(out[:4], uint32(8+len(payload)))
	copy(out[4:8], kind)
	return append(out, payload...)
}

func mp4TrackBytes(handler, language string, sampleEntry []byte) []byte {
	return mp4TrackBytesWithExtra(handler, language, sampleEntry, nil)
}

func mp4TrackBytesWithExtra(handler, language string, sampleEntry []byte, extra []byte) []byte {
	languageCode := uint16(language[0]-0x60)<<10 | uint16(language[1]-0x60)<<5 | uint16(language[2]-0x60)
	mdhd := make([]byte, 22)
	binary.BigEndian.PutUint32(mdhd[12:16], 1000)
	binary.BigEndian.PutUint32(mdhd[16:20], 10000)
	binary.BigEndian.PutUint16(mdhd[20:22], languageCode)
	hdlr := make([]byte, 12)
	copy(hdlr[8:12], handler)
	stsd := make([]byte, 8)
	binary.BigEndian.PutUint32(stsd[4:8], 1)
	stsd = append(stsd, sampleEntry...)
	stbl := mp4BoxBytes("stbl", mp4BoxBytes("stsd", stsd))
	minf := mp4BoxBytes("minf", stbl)
	mdia := mp4BoxBytes("mdia", append(append(mp4BoxBytes("mdhd", mdhd), mp4BoxBytes("hdlr", hdlr)...), minf...))
	return mp4BoxBytes("trak", append(mdia, extra...))
}


func TestParseMP4MetadataSupportsExtendedSizeMoovBox(t *testing.T) {
	payload := mp4TrackBytes("vide", "eng", mp4BoxBytes("avc1", make([]byte, 78)))
	moov := make([]byte, 16, 16+len(payload))
	binary.BigEndian.PutUint32(moov[:4], 1)
	copy(moov[4:8], "moov")
	binary.BigEndian.PutUint64(moov[8:16], uint64(16+len(payload)))
	moov = append(moov, payload...)
	got, err := parseMP4Metadata(moov)
	if err != nil {
		t.Fatalf("parseMP4Metadata() with extended-size moov: %v", err)
	}
	if len(got.Tracks) != 1 || got.Tracks[0].Type != 1 {
		t.Fatalf("metadata = %+v", got)
	}
}

func TestParseMP4MetadataSupportsZeroSizedFinalMoovBox(t *testing.T) {
	payload := mp4TrackBytes("vide", "eng", mp4BoxBytes("avc1", make([]byte, 78)))
	moov := append([]byte{0, 0, 0, 0, 'm', 'o', 'o', 'v'}, payload...)
	got, err := parseMP4Metadata(moov)
	if err != nil {
		t.Fatalf("parseMP4Metadata() with size-zero moov: %v", err)
	}
	if len(got.Tracks) != 1 || got.Tracks[0].Type != 1 {
		t.Fatalf("metadata = %+v", got)
	}
}

func TestParseMP4MetadataSupportsVersionOneMovieHeader(t *testing.T) {
	mvhd := make([]byte, 32)
	mvhd[0] = 1
	binary.BigEndian.PutUint32(mvhd[20:24], 1000)
	binary.BigEndian.PutUint64(mvhd[24:32], 300000)
	moov := mp4BoxBytes("moov", append(mp4BoxBytes("mvhd", mvhd), mp4TrackBytes("vide", "eng", mp4BoxBytes("avc1", make([]byte, 78)))...))
	got, err := parseMP4Metadata(moov)
	if err != nil {
		t.Fatalf("parseMP4Metadata() version-one mvhd: %v", err)
	}
	if got.DurationSeconds != 300 {
		t.Fatalf("duration = %v, want 300", got.DurationSeconds)
	}
}


func TestParseMP4SampleDescriptionsRejectsEmptyAndTrailingData(t *testing.T) {
	if err := parseMP4SampleDescriptions(make([]byte, 8), &mediaTrackMetadata{Type: 1}); !errors.Is(err, errMetadataIncomplete) {
		t.Fatalf("empty stsd error = %v, want errMetadataIncomplete", err)
	}
	stsd := make([]byte, 8)
	binary.BigEndian.PutUint32(stsd[4:8], 1)
	stsd = append(stsd, mp4BoxBytes("avc1", make([]byte, 78))...)
	stsd = append(stsd, 0xFF)
	if err := parseMP4SampleDescriptions(stsd, &mediaTrackMetadata{Type: 1}); !errors.Is(err, errMalformedEBML) {
		t.Fatalf("trailing stsd data error = %v, want errMalformedEBML", err)
	}
}
