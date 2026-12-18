package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
)

type mp4Box struct {
	kind string
	payload []byte
	start int
	end int
}

func parseMP4Metadata(data []byte) (mediaMetadata, error) {
	if int64(len(data)) > maxPartialReadBytes {
		return mediaMetadata{}, errMalformedEBML
	}
	if len(data) == 0 {
		return mediaMetadata{}, errMetadataIncomplete
	}
	moov, err := findMP4Moov(data)
	if err != nil {
		return mediaMetadata{}, err
	}
	metadata, err := parseMP4Moov(moov.payload)
	if err != nil {
		return mediaMetadata{}, err
	}
	metadata.Container = "mp4"
	return metadata, nil
}

func findMP4Moov(data []byte) (mp4Box, error) {
	foundIncomplete := false
	for search := 4; search+4 <= len(data); {
		index := bytes.Index(data[search:], []byte("moov"))
		if index < 0 {
			break
		}
		typeOffset := search + index
		start := typeOffset - 4
		box, err := readMP4Box(data, start)
		if err == nil && box.kind == "moov" {
			return box, nil
		}
		if errors.Is(err, errMetadataIncomplete) {
			foundIncomplete = true
		}
		search = typeOffset + 4
	}
	if foundIncomplete || len(data) >= 8 && string(data[4:8]) == "ftyp" {
		return mp4Box{}, errMetadataIncomplete
	}
	return mp4Box{}, errUnsupportedContainer
}

func readMP4Box(data []byte, offset int) (mp4Box, error) {
	if offset < 0 || offset+8 > len(data) {
		return mp4Box{}, errMetadataIncomplete
	}
	size32 := uint64(binary.BigEndian.Uint32(data[offset : offset+4]))
	kind := string(data[offset+4 : offset+8])
	headerSize := 8
	size := size32
	switch size32 {
	case 0:
		size = uint64(len(data) - offset)
	case 1:
		if offset+16 > len(data) {
			return mp4Box{}, errMetadataIncomplete
		}
		size = binary.BigEndian.Uint64(data[offset+8 : offset+16])
		headerSize = 16
	}
	if size < uint64(headerSize) || size > uint64(^uint(0)>>1) {
		return mp4Box{}, errMalformedEBML
	}
	if size > uint64(len(data)-offset) {
		return mp4Box{}, errMetadataIncomplete
	}
	end := offset + int(size)
	return mp4Box{kind: kind, payload: data[offset+headerSize : end], start: offset, end: end}, nil
}

func parseMP4Moov(data []byte) (mediaMetadata, error) {
	var metadata mediaMetadata
	for offset := 0; offset < len(data); {
		box, err := readMP4Box(data, offset)
		if err != nil {
			return mediaMetadata{}, err
		}
		switch box.kind {
		case "mvhd":
			metadata.DurationSeconds = parseMP4MovieDuration(box.payload)
		case "trak":
			track, trackErr := parseMP4Track(box.payload)
			if trackErr != nil {
				return mediaMetadata{}, trackErr
			}
			if track.Type != 2 { metadata.Tracks = append(metadata.Tracks, track) }
		}
		offset = box.end
	}
	if len(metadata.Tracks) == 0 {
		return mediaMetadata{}, errMetadataIncomplete
	}
	return metadata, nil
}

func parseMP4Track(data []byte) (mediaTrackMetadata, error) {
	var track mediaTrackMetadata
	var handler string
	for offset := 0; offset < len(data); {
		box, err := readMP4Box(data, offset)
		if err != nil {
			return mediaTrackMetadata{}, err
		}
		switch box.kind {
		case "mdia":
			if err := parseMP4Media(box.payload, &track, &handler); err != nil {
				return mediaTrackMetadata{}, err
			}
		case "udta", "meta":
			if mp4ForcedMarker(box.payload) {
				track.Forced = true
				track.ForcedKnown = true
			}
		}
		offset = box.end
	}
	switch handler {
	case "vide":
		track.Type = 1
	case "soun":
		track.Type = 2
	case "subt", "sbtl", "text", "clcp":
		track.Type = 17
	}
	return track, nil
}

func parseMP4Media(data []byte, track *mediaTrackMetadata, handler *string) error {
	for offset := 0; offset < len(data); {
		box, err := readMP4Box(data, offset)
		if err != nil {
			return err
		}
		switch box.kind {
		case "hdlr":
			if len(box.payload) < 12 {
				return errMetadataIncomplete
			}
			*handler = string(box.payload[8:12])
			switch *handler {
			case "vide":
				track.Type = 1
			case "soun":
				track.Type = 2
			case "subt", "sbtl", "text", "clcp":
				track.Type = 17
			}
		case "mdhd":
			track.Language = parseMP4Language(box.payload)
		case "elng":
			if len(box.payload) < 4 {
				return errMetadataIncomplete
			}
			track.LanguageIETF = ebmlString(box.payload[4:])
		case "minf":
			if err := parseMP4Minf(box.payload, track); err != nil {
				return err
			}
		}
		offset = box.end
	}
	return nil
}

func parseMP4Minf(data []byte, track *mediaTrackMetadata) error {
	for offset := 0; offset < len(data); {
		box, err := readMP4Box(data, offset)
		if err != nil {
			return err
		}
		if box.kind == "stbl" {
			if err := parseMP4Stbl(box.payload, track); err != nil {
				return err
			}
		}
		offset = box.end
	}
	return nil
}

func parseMP4Stbl(data []byte, track *mediaTrackMetadata) error {
	for offset := 0; offset < len(data); {
		box, err := readMP4Box(data, offset)
		if err != nil {
			return err
		}
		if box.kind == "stsd" {
			if err := parseMP4SampleDescriptions(box.payload, track); err != nil {
				return err
			}
		}
		offset = box.end
	}
	return nil
}

func parseMP4SampleDescriptions(data []byte, track *mediaTrackMetadata) error {
	if len(data) < 8 {
		return errMetadataIncomplete
	}
	entryCount := binary.BigEndian.Uint32(data[4:8])
	if entryCount == 0 {
		return errMetadataIncomplete
	}
	offset := 8
	for i := uint32(0); i < entryCount; i++ {
		entry, err := readMP4Box(data, offset)
		if err != nil {
			return err
		}
		track.CodecID = entry.kind
		switch entry.kind {
		case "avc1", "avc3", "hvc1", "hev1", "av01", "vp09", "dvhe", "dvh1":
			if len(entry.payload) < 78 {
				return errMetadataIncomplete
			}
			track.Width = uint64(binary.BigEndian.Uint16(entry.payload[24:26]))
			track.Height = uint64(binary.BigEndian.Uint16(entry.payload[26:28]))
			if entry.kind == "dvhe" || entry.kind == "dvh1" {
				track.DolbyVision = true
			}
			if err := parseMP4SampleEntryChildren(entry.payload[78:], track); err != nil {
				return err
			}
		case "mp4a", "ac-3", "ec-3", "Opus", "alac":
			if len(entry.payload) < 28 {
				return errMetadataIncomplete
			}
			track.Channels = uint64(binary.BigEndian.Uint16(entry.payload[16:18]))
			track.SampleRate = float64(binary.BigEndian.Uint32(entry.payload[24:28])) / 65536
			if err := parseMP4SampleEntryChildren(entry.payload[28:], track); err != nil {
				return err
			}
		default:
			if track.Type == 17 {
				track.ForcedKnown = false
			}
		}
		offset = entry.end
	}
	if offset != len(data) {
		return errMalformedEBML
	}
	return nil
}

func parseMP4SampleEntryChildren(data []byte, track *mediaTrackMetadata) error {
	for offset := 0; offset < len(data); {
		box, err := readMP4Box(data, offset)
		if err != nil {
			return err
		}
		switch box.kind {
		case "colr":
			if len(box.payload) >= 10 && string(box.payload[:4]) == "nclx" {
				track.ColourPrimaries = uint64(binary.BigEndian.Uint16(box.payload[4:6]))
				track.TransferCharacteristics = uint64(binary.BigEndian.Uint16(box.payload[6:8]))
			}
		case "dvcC", "dvvC":
			track.DolbyVision = true
		}
		offset = box.end
	}
	return nil
}

func parseMP4MovieDuration(data []byte) float64 {
	if len(data) < 20 {
		return 0
	}
	if data[0] == 1 {
		if len(data) < 32 {
			return 0
		}
		timescale := binary.BigEndian.Uint32(data[20:24])
		duration := binary.BigEndian.Uint64(data[24:32])
		if timescale == 0 {
			return 0
		}
		return float64(duration) / float64(timescale)
	}
	timescale := binary.BigEndian.Uint32(data[12:16])
	duration := binary.BigEndian.Uint32(data[16:20])
	if timescale == 0 {
		return 0
	}
	return float64(duration) / float64(timescale)
}

func parseMP4Language(data []byte) string {
	if len(data) < 22 {
		return ""
	}
	offset := 20
	if data[0] == 1 {
		offset = 32
	}
	if len(data) < offset+2 {
		return ""
	}
	value := binary.BigEndian.Uint16(data[offset : offset+2])
	if value == 0 {
		return "und"
	}
	letters := []byte{
		byte((value>>10)&0x1F) + 0x60,
		byte((value>>5)&0x1F) + 0x60,
		byte(value&0x1F) + 0x60,
	}
	for _, letter := range letters {
		if letter < 'a' || letter > 'z' {
			return ""
		}
	}
	return string(letters)
}

func mp4ForcedMarker(data []byte) bool {
	return strings.Contains(strings.ToLower(string(data)), "forced-subtitle") ||
		strings.Contains(strings.ToLower(string(data)), "forced subtitle")
}

func describeMP4Error(err error) string {
	if errors.Is(err, errMetadataIncomplete) {
		return "MP4 movie metadata is not fully available yet"
	}
	if errors.Is(err, errUnsupportedContainer) {
		return "container is not ISO Base Media File Format"
	}
	return fmt.Sprintf("MP4 metadata parsing failed: %v", err)
}
