package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strings"
)

var (
	errMetadataIncomplete = errors.New("media metadata is not fully available yet")
	errUnsupportedContainer = errors.New("unsupported media container")
	errMalformedEBML = errors.New("malformed EBML data")
)

const (
	maxEBMLElementCount = 100000

	ebmlIDHeader  = 0x1A45DFA3
	ebmlIDSegment = 0x18538067
	ebmlIDInfo    = 0x1549A966
	ebmlIDTracks  = 0x1654AE6B
	ebmlIDTrackEntry = 0xAE
	ebmlIDTrackNumber = 0xD7
	ebmlIDTrackType = 0x83
	ebmlIDCodecID = 0x86
	ebmlIDLanguage = 0x22B59C
	ebmlIDLanguageIETF = 0x22B59D
	ebmlIDFlagDefault = 0x88
	ebmlIDFlagForced = 0x55AA
	ebmlIDVideo = 0xE0
	ebmlIDPixelWidth = 0xB0
	ebmlIDPixelHeight = 0xBA
	ebmlIDColour = 0x55B0
	ebmlIDTransferCharacteristics = 0x55BA
	ebmlIDColourPrimaries = 0x55BB
	ebmlIDMaxCLL = 0x55BC
	ebmlIDMaxFALL = 0x55BD
	ebmlIDAudio = 0xE1
	ebmlIDChannels = 0x9F
	ebmlIDSamplingFrequency = 0xB5
	ebmlIDTimecodeScale = 0x2AD7B1
	ebmlIDDuration = 0x4489
)

type mediaTrackMetadata struct {
	Number uint64
	Type uint64
	CodecID string
	Language string
	LanguageIETF string
	Default bool
	Forced bool
	ForcedKnown bool
	DolbyVision bool
	Width uint64
	Height uint64
	Channels uint64
	SampleRate float64
	TransferCharacteristics uint64
	ColourPrimaries uint64
	MaxCLL uint64
	MaxFALL uint64
}

type mediaMetadata struct {
	Container string
	DurationSeconds float64
	Tracks []mediaTrackMetadata
}

type ebmlElement struct {
	id uint64
	size uint64
	payload int
	end int
	unknownSize bool
}

func parseMatroskaMetadata(data []byte) (mediaMetadata, error) {
	if int64(len(data)) > maxPartialReadBytes {
		return mediaMetadata{}, errMalformedEBML
	}
	if len(data) == 0 {
		return mediaMetadata{}, errMetadataIncomplete
	}
	header, err := readEBMLElement(data, 0)
	if err != nil {
		return mediaMetadata{}, err
	}
	if header.id != ebmlIDHeader {
		return mediaMetadata{}, errUnsupportedContainer
	}
	if header.unknownSize {
		return mediaMetadata{}, errMalformedEBML
	}
	if header.end > len(data) {
		return mediaMetadata{}, errMetadataIncomplete
	}
	segment, err := readEBMLElement(data, header.end)
	if err != nil {
		return mediaMetadata{}, err
	}
	if segment.id != ebmlIDSegment {
		return mediaMetadata{}, errMalformedEBML
	}
	if !segment.unknownSize && segment.end < segment.payload {
		return mediaMetadata{}, errMalformedEBML
	}

	availableEnd := len(data)
	if !segment.unknownSize && segment.end < availableEnd {
		availableEnd = segment.end
	}
	result := mediaMetadata{Container: "matroska"}
	timecodeScale := uint64(1_000_000)
	offset := segment.payload
	count := 0
	for offset < availableEnd {
		count++
		if count > maxEBMLElementCount {
			return mediaMetadata{}, errMalformedEBML
		}
		child, childErr := readEBMLElement(data[:availableEnd], offset)
		if childErr != nil {
			return mediaMetadata{}, errMetadataIncomplete
		}
		if child.unknownSize || child.end > availableEnd {
			return mediaMetadata{}, errMetadataIncomplete
		}
		switch child.id {
		case ebmlIDInfo:
			scale, duration, infoErr := parseEBMLInfo(data[child.payload:child.end])
			if infoErr != nil {
				return mediaMetadata{}, infoErr
			}
			if scale > 0 {
				timecodeScale = scale
			}
			if duration > 0 {
				result.DurationSeconds = duration * float64(timecodeScale) / 1_000_000_000
			}
		case ebmlIDTracks:
			tracks, tracksErr := parseEBMLTracks(data[child.payload:child.end])
			if tracksErr != nil {
				return mediaMetadata{}, tracksErr
			}
			if len(tracks) == 0 {
				return mediaMetadata{}, errMalformedEBML
			}
			result.Tracks = tracks
			return result, nil
		}
		offset = child.end
	}
	return mediaMetadata{}, errMetadataIncomplete
}

func parseEBMLInfo(data []byte) (uint64, float64, error) {
	scale := uint64(1_000_000)
	var duration float64
	count := 0
	for offset := 0; offset < len(data); {
		count++
		if count > maxEBMLElementCount {
			return 0, 0, errMalformedEBML
		}
		child, err := readEBMLElement(data, offset)
		if err != nil || child.unknownSize || child.end > len(data) {
			return 0, 0, errMetadataIncomplete
		}
		switch child.id {
		case ebmlIDTimecodeScale:
			value, valueErr := ebmlUnsigned(data[child.payload:child.end])
			if valueErr != nil {
				return 0, 0, valueErr
			}
			scale = value
		case ebmlIDDuration:
			value, valueErr := ebmlFloat(data[child.payload:child.end])
			if valueErr != nil {
				return 0, 0, valueErr
			}
			duration = value
		}
		offset = child.end
	}
	return scale, duration, nil
}

func parseEBMLTracks(data []byte) ([]mediaTrackMetadata, error) {
	var tracks []mediaTrackMetadata
	count := 0
	for offset := 0; offset < len(data); {
		count++
		if count > maxEBMLElementCount {
			return nil, errMalformedEBML
		}
		child, err := readEBMLElement(data, offset)
		if err != nil || child.unknownSize || child.end > len(data) {
			return nil, errMetadataIncomplete
		}
		if child.id == ebmlIDTrackEntry {
			track, trackErr := parseEBMLTrackEntry(data[child.payload:child.end])
			if trackErr != nil {
				return nil, trackErr
			}
			if track.Type != 2 { tracks = append(tracks, track) }
		}
		offset = child.end
	}
	return tracks, nil
}

func parseEBMLTrackEntry(data []byte) (mediaTrackMetadata, error) {
	track := mediaTrackMetadata{Default: true, ForcedKnown: true, Language: "eng"}
	count := 0
	for offset := 0; offset < len(data); {
		count++
		if count > maxEBMLElementCount {
			return mediaTrackMetadata{}, errMalformedEBML
		}
		child, err := readEBMLElement(data, offset)
		if err != nil || child.unknownSize || child.end > len(data) {
			return mediaTrackMetadata{}, errMetadataIncomplete
		}
		value := data[child.payload:child.end]
		switch child.id {
		case ebmlIDTrackNumber:
			track.Number, err = ebmlUnsigned(value)
		case ebmlIDTrackType:
			track.Type, err = ebmlUnsigned(value)
		case ebmlIDCodecID:
			track.CodecID = ebmlString(value)
		case ebmlIDLanguage:
			track.Language = ebmlString(value)
		case ebmlIDLanguageIETF:
			track.LanguageIETF = ebmlString(value)
		case ebmlIDFlagDefault:
			var number uint64
			number, err = ebmlUnsigned(value)
			track.Default = number != 0
		case ebmlIDFlagForced:
			var number uint64
			number, err = ebmlUnsigned(value)
			track.Forced = number != 0
		case ebmlIDVideo:
			err = parseEBMLVideo(value, &track)
		case ebmlIDAudio:
			err = parseEBMLAudio(value, &track)
		}
		if err != nil {
			return mediaTrackMetadata{}, err
		}
		offset = child.end
	}
	if track.Type == 0 || track.CodecID == "" {
		return mediaTrackMetadata{}, errMetadataIncomplete
	}
	return track, nil
}

func parseEBMLVideo(data []byte, track *mediaTrackMetadata) error {
	count := 0
	for offset := 0; offset < len(data); {
		count++
		if count > maxEBMLElementCount {
			return errMalformedEBML
		}
		child, err := readEBMLElement(data, offset)
		if err != nil || child.unknownSize || child.end > len(data) {
			return errMetadataIncomplete
		}
		switch child.id {
		case ebmlIDPixelWidth:
			track.Width, err = ebmlUnsigned(data[child.payload:child.end])
		case ebmlIDPixelHeight:
			track.Height, err = ebmlUnsigned(data[child.payload:child.end])
		case ebmlIDColour:
			err = parseEBMLColour(data[child.payload:child.end], track)
		}
		if err != nil {
			return err
		}
		offset = child.end
	}
	return nil
}

func parseEBMLColour(data []byte, track *mediaTrackMetadata) error {
	count := 0
	for offset := 0; offset < len(data); {
		count++
		if count > maxEBMLElementCount {
			return errMalformedEBML
		}
		child, err := readEBMLElement(data, offset)
		if err != nil || child.unknownSize || child.end > len(data) {
			return errMetadataIncomplete
		}
		switch child.id {
		case ebmlIDTransferCharacteristics:
			track.TransferCharacteristics, err = ebmlUnsigned(data[child.payload:child.end])
		case ebmlIDColourPrimaries:
			track.ColourPrimaries, err = ebmlUnsigned(data[child.payload:child.end])
		case ebmlIDMaxCLL:
			track.MaxCLL, err = ebmlUnsigned(data[child.payload:child.end])
		case ebmlIDMaxFALL:
			track.MaxFALL, err = ebmlUnsigned(data[child.payload:child.end])
		}
		if err != nil {
			return err
		}
		offset = child.end
	}
	return nil
}

func parseEBMLAudio(data []byte, track *mediaTrackMetadata) error {
	count := 0
	for offset := 0; offset < len(data); {
		count++
		if count > maxEBMLElementCount {
			return errMalformedEBML
		}
		child, err := readEBMLElement(data, offset)
		if err != nil || child.unknownSize || child.end > len(data) {
			return errMetadataIncomplete
		}
		switch child.id {
		case ebmlIDChannels:
			track.Channels, err = ebmlUnsigned(data[child.payload:child.end])
		case ebmlIDSamplingFrequency:
			track.SampleRate, err = ebmlFloat(data[child.payload:child.end])
		}
		if err != nil {
			return err
		}
		offset = child.end
	}
	return nil
}

func readEBMLElement(data []byte, offset int) (ebmlElement, error) {
	if offset < 0 || offset >= len(data) {
		return ebmlElement{}, errMetadataIncomplete
	}
	idLength, ok := ebmlVINTLength(data[offset], 4)
	if !ok || offset+idLength >= len(data) {
		return ebmlElement{}, errMetadataIncomplete
	}
	var id uint64
	for i := 0; i < idLength; i++ {
		id = (id << 8) | uint64(data[offset+i])
	}
	sizeOffset := offset + idLength
	sizeLength, ok := ebmlVINTLength(data[sizeOffset], 8)
	if !ok || sizeOffset+sizeLength > len(data) {
		return ebmlElement{}, errMetadataIncomplete
	}
	first := data[sizeOffset]
	marker := byte(0x80 >> (sizeLength - 1))
	value := uint64(first &^ marker)
	for i := 1; i < sizeLength; i++ {
		value = (value << 8) | uint64(data[sizeOffset+i])
	}
	unknown := value == (uint64(1)<<(7*sizeLength))-1
	payload := sizeOffset + sizeLength
	if unknown {
		return ebmlElement{id: id, payload: payload, end: len(data), unknownSize: true}, nil
	}
	maxInt := uint64(^uint(0) >> 1)
	if value > maxInt-uint64(payload) {
		return ebmlElement{}, errMalformedEBML
	}
	return ebmlElement{id: id, size: value, payload: payload, end: payload + int(value)}, nil
}

func ebmlVINTLength(first byte, max int) (int, bool) {
	if first == 0 {
		return 0, false
	}
	mask := byte(0x80)
	for length := 1; length <= max; length++ {
		if first&mask != 0 {
			return length, true
		}
		mask >>= 1
	}
	return 0, false
}

func ebmlUnsigned(data []byte) (uint64, error) {
	if len(data) == 0 || len(data) > 8 {
		return 0, errMalformedEBML
	}
	var value uint64
	for _, b := range data {
		value = (value << 8) | uint64(b)
	}
	return value, nil
}

func ebmlFloat(data []byte) (float64, error) {
	var value float64
	switch len(data) {
	case 4:
		value = float64(math.Float32frombits(binary.BigEndian.Uint32(data)))
	case 8:
		value = math.Float64frombits(binary.BigEndian.Uint64(data))
	default:
		return 0, errMalformedEBML
	}
	if math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
		return 0, errMalformedEBML
	}
	return value, nil
}

func ebmlString(data []byte) string {
	return strings.TrimSpace(strings.TrimRight(string(data), "\x00"))
}

func describeEBMLError(err error) string {
	switch {
	case errors.Is(err, errMetadataIncomplete):
		return "metadata is not available yet"
	case errors.Is(err, errUnsupportedContainer):
		return "container is not Matroska/EBML"
	case errors.Is(err, errMalformedEBML):
		return "container metadata is malformed"
	default:
		return fmt.Sprintf("metadata parsing failed: %v", err)
	}
}
