package main

import (
	"encoding/binary"
	"errors"
	"math"
	"testing"
)

func TestParseMatroskaMetadataExtractsAudioAndSubtitleTracks(t *testing.T) {
	audio := ebmlElementBytes(0xAE,
		ebmlElementBytes(0xD7, []byte{1}),
		ebmlElementBytes(0x83, []byte{2}),
		ebmlElementBytes(0x86, []byte("A_AAC")),
		ebmlElementBytes(0x22B59C, []byte("fra")),
		ebmlElementBytes(0x88, []byte{1}),
		ebmlElementBytes(0xE1,
			ebmlElementBytes(0x9F, []byte{2}),
			ebmlElementBytes(0xB5, ebmlFloat32Bytes(48000)),
		),
	)
	subtitle := ebmlElementBytes(0xAE,
		ebmlElementBytes(0xD7, []byte{2}),
		ebmlElementBytes(0x83, []byte{17}),
		ebmlElementBytes(0x86, []byte("S_TEXT/UTF8")),
		ebmlElementBytes(0x22B59D, []byte("fr-FR")),
		ebmlElementBytes(0x55AA, []byte{1}),
	)
	video := ebmlElementBytes(0xAE,
		ebmlElementBytes(0xD7, []byte{3}),
		ebmlElementBytes(0x83, []byte{1}),
		ebmlElementBytes(0x86, []byte("V_MPEG4/ISO/AVC")),
		ebmlElementBytes(0xE0,
			ebmlElementBytes(0xB0, []byte{7, 128}),
			ebmlElementBytes(0xBA, []byte{4, 56}),
			ebmlElementBytes(0x55B0,
				ebmlElementBytes(0x55BA, []byte{16}),
				ebmlElementBytes(0x55BB, []byte{9}),
				ebmlElementBytes(0x55BC, []byte{0x03, 0xE8}),
			),
		),
	)
	tracks := ebmlElementBytes(0x1654AE6B, audio, subtitle, video)
	segment := append([]byte{0x18, 0x53, 0x80, 0x67, 0xFF}, tracks...)
	data := append(ebmlElementBytes(0x1A45DFA3), segment...)

	got, err := parseMatroskaMetadata(data)
	if err != nil {
		t.Fatalf("parseMatroskaMetadata() error = %v", err)
	}
	if got.Container != "matroska" || len(got.Tracks) != 3 {
		t.Fatalf("metadata = %+v", got)
	}
	if got.Tracks[0].Type != 2 || got.Tracks[0].Language != "fra" || got.Tracks[0].Channels != 2 || got.Tracks[0].SampleRate != 48000 {
		t.Fatalf("audio track = %+v", got.Tracks[0])
	}
	if got.Tracks[1].Type != 17 || got.Tracks[1].LanguageIETF != "fr-FR" || !got.Tracks[1].Forced || !got.Tracks[1].Default {
		t.Fatalf("subtitle track = %+v", got.Tracks[1])
	}
	if got.Tracks[2].Type != 1 || got.Tracks[2].Width != 1920 || got.Tracks[2].Height != 1080 || got.Tracks[2].TransferCharacteristics != 16 || got.Tracks[2].ColourPrimaries != 9 || got.Tracks[2].MaxCLL != 1000 {
		t.Fatalf("video track = %+v", got.Tracks[2])
	}
}

func TestParseMatroskaMetadataReturnsIncompleteForTruncatedTracks(t *testing.T) {
	track := ebmlElementBytes(0xAE,
		ebmlElementBytes(0x83, []byte{2}),
		ebmlElementBytes(0x86, []byte("A_AAC")),
	)
	tracks := ebmlElementBytes(0x1654AE6B, track)
	data := append(ebmlElementBytes(0x1A45DFA3), []byte{0x18, 0x53, 0x80, 0x67, 0xFF}...)
	data = append(data, tracks[:len(tracks)-1]...)
	_, err := parseMatroskaMetadata(data)
	if !errors.Is(err, errMetadataIncomplete) {
		t.Fatalf("error = %v, want errMetadataIncomplete", err)
	}
}

func TestParseMatroskaMetadataRejectsOtherContainer(t *testing.T) {
	_, err := parseMatroskaMetadata([]byte("not an EBML file"))
	if !errors.Is(err, errMetadataIncomplete) && !errors.Is(err, errUnsupportedContainer) {
		t.Fatalf("error = %v, want incomplete or unsupported", err)
	}
}

func ebmlElementBytes(id uint64, payloads ...[]byte) []byte {
	payload := []byte{}
	for _, part := range payloads {
		payload = append(payload, part...)
	}
	idBytes := []byte{}
	for shift := 56; shift >= 0; shift -= 8 {
		b := byte(id >> shift)
		if len(idBytes) > 0 || b != 0 {
			idBytes = append(idBytes, b)
		}
	}
	size := byte(0x80 | byte(len(payload)))
	return append(append(idBytes, size), payload...)
}

func ebmlFloat32Bytes(value float32) []byte {
	out := make([]byte, 4)
	binary.BigEndian.PutUint32(out, math.Float32bits(value))
	return out
}


func TestParseMatroskaMetadataAcceptsKnownSegmentLargerThanAvailablePrefix(t *testing.T) {
	track := ebmlElementBytes(0xAE,
		ebmlElementBytes(0x83, []byte{2}),
		ebmlElementBytes(0x86, []byte("A_AAC")),
	)
	tracks := ebmlElementBytes(0x1654AE6B, track)
	// The segment declares 100 bytes, while this inspection prefix contains
	// only the beginning. Its complete Tracks element is already available.
	segment := append([]byte{0x18, 0x53, 0x80, 0x67, 0xE4}, tracks...)
	data := append(ebmlElementBytes(0x1A45DFA3), segment...)
	got, err := parseMatroskaMetadata(data)
	if err != nil {
		t.Fatalf("parseMatroskaMetadata() error = %v", err)
	}
	if len(got.Tracks) != 1 || got.Tracks[0].CodecID != "A_AAC" {
		t.Fatalf("metadata = %+v", got)
	}
}


func TestParseMatroskaMetadataDoesNotAcceptUnknownSizedTrackEntry(t *testing.T) {
	unknownSizedTrack := append([]byte{0xAE, 0xFF}, ebmlElementBytes(0x83, []byte{2})...)
	tracks := ebmlElementBytes(0x1654AE6B, unknownSizedTrack)
	segment := append([]byte{0x18, 0x53, 0x80, 0x67, 0xFF}, tracks...)
	data := append(ebmlElementBytes(0x1A45DFA3), segment...)
	_, err := parseMatroskaMetadata(data)
	if !errors.Is(err, errMetadataIncomplete) {
		t.Fatalf("error = %v, want errMetadataIncomplete", err)
	}
}

func TestReadEBMLElementRejectsInvalidVINTMarker(t *testing.T) {
	_, err := readEBMLElement([]byte{0x00, 0x80}, 0)
	if !errors.Is(err, errMetadataIncomplete) {
		t.Fatalf("error = %v, want errMetadataIncomplete", err)
	}
}


func TestParseEBMLTrackEntryRequiresTypeAndCodec(t *testing.T) {
	for name, data := range map[string][]byte{
		"missing type": ebmlElementBytes(0xAE, ebmlElementBytes(0x86, []byte("A_AAC"))),
		"missing codec": ebmlElementBytes(0xAE, ebmlElementBytes(0x83, []byte{2})),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := parseEBMLTrackEntry(data[2:])
			if !errors.Is(err, errMetadataIncomplete) {
				t.Fatalf("error = %v, want errMetadataIncomplete", err)
			}
		})
	}
}


func TestEBMLFloatRejectsNonFiniteAndNegativeValues(t *testing.T) {
	for name, value := range map[string]float64{
		"NaN": math.NaN(),
		"positive infinity": math.Inf(1),
		"negative infinity": math.Inf(-1),
		"negative": -1,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := ebmlFloat(ebmlFloat32Bytes(float32(value))); !errors.Is(err, errMalformedEBML) {
				t.Fatalf("ebmlFloat() error = %v, want errMalformedEBML", err)
			}
		})
	}
	got, err := ebmlFloat(ebmlFloat32Bytes(48000))
	if err != nil || got != 48000 {
		t.Fatalf("valid sample rate = %v, error = %v", got, err)
	}
}
