package main

import "testing"

// These fuzz targets run their seed corpus during ordinary go test and can be
// extended with "go test -fuzz" when changing the bounded container parsers.
// The parsers must reject malformed or truncated input without panicking.
func FuzzParseMatroskaMetadataNeverPanics(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{0x1A, 0x45, 0xDF, 0xA3})
	f.Add(ebmlElementBytes(0x1A45DFA3))
	f.Add(append(ebmlElementBytes(0x1A45DFA3), 0x18, 0x53, 0x80, 0x67, 0xFF))
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = parseMatroskaMetadata(data)
	})
}

func FuzzParseMP4MetadataNeverPanics(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{0, 0, 0, 8, 'f', 't', 'y', 'p'})
	f.Add(mp4BoxBytes("ftyp", []byte("isom")))
	f.Add(mp4BoxBytes("moov", nil))
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = parseMP4Metadata(data)
	})
}
