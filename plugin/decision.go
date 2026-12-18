package main

import (
	"fmt"
	"os"
	"sort"
	"strings"
	"time"
)

type decisionStatus string

const (
	decisionPass decisionStatus = "PASS"
	decisionReject decisionStatus = "REJECT"
	decisionReview decisionStatus = "REVIEW"
)

type decisionPolicy struct {
	RequiredAudioLanguages []string
	RequiredForcedSubtitleLanguages []string
}

type decisionResult struct {
	Status decisionStatus
	Reasons []string
	DecidedAt time.Time
}

func decisionPolicyFromEnvironment() decisionPolicy {
	return decisionPolicy{
		RequiredAudioLanguages: parseLanguageList(os.Getenv("HOLYARRS_PLUGIN_SETTING_REQUIRED_AUDIO_LANGUAGES")),
		RequiredForcedSubtitleLanguages: parseLanguageList(os.Getenv("HOLYARRS_PLUGIN_SETTING_REQUIRED_FORCED_SUBTITLE_LANGUAGES")),
	}
}

func parseLanguageList(raw string) []string {
	seen := make(map[string]bool)
	var out []string
	for _, part := range strings.FieldsFunc(raw, func(r rune) bool { return r == ',' || r == ';' || r == '\n' }) {
		lang := canonicalLanguage(part)
		if lang == "" || seen[lang] {
			continue
		}
		seen[lang] = true
		out = append(out, lang)
	}
	sort.Strings(out)
	return out
}

func canonicalLanguage(raw string) string {
	value := strings.ToLower(strings.TrimSpace(strings.ReplaceAll(raw, "_", "-")))
	if value == "" || value == "und" || value == "unknown" {
		return ""
	}
	if index := strings.IndexByte(value, '-'); index >= 0 {
		value = value[:index]
	}
	aliases := map[string]string{
		"fr": "fr", "fra": "fr", "fre": "fr",
		"en": "en", "eng": "en",
		"es": "es", "spa": "es",
		"de": "de", "deu": "de", "ger": "de",
		"it": "it", "ita": "it",
		"pt": "pt", "por": "pt",
		"ja": "ja", "jpn": "ja",
		"ko": "ko", "kor": "ko",
		"zh": "zh", "zho": "zh", "chi": "zh",
		"ru": "ru", "rus": "ru",
		"nl": "nl", "nld": "nl", "dut": "nl",
		"ar": "ar", "ara": "ar",
	}
	if alias, ok := aliases[value]; ok {
		return alias
	}
	if len(value) < 2 || len(value) > 3 {
		return ""
	}
	for _, r := range value {
		if r < 'a' || r > 'z' {
			return ""
		}
	}
	return value
}

func evaluateMedia(metadata mediaMetadata, policy decisionPolicy) decisionResult {
	result := decisionResult{Status: decisionPass, DecidedAt: time.Now().UTC()}
	addReview := func(reason string) {
		result.Status = decisionReview
		result.Reasons = append(result.Reasons, reason)
	}
	addReject := func(reason string) {
		if result.Status != decisionReview {
			result.Status = decisionReject
		}
		result.Reasons = append(result.Reasons, reason)
	}

	if len(metadata.Tracks) == 0 {
		addReview("La liste des pistes est vide ou incomplète.")
		return result
	}
	hasVideo := false
	for _, track := range metadata.Tracks {
		if track.Type == 1 {
			hasVideo = true
			break
		}
	}
	if !hasVideo {
		addReview("Aucune piste vidéo identifiable dans les métadonnées.")
	}

	if len(policy.RequiredAudioLanguages) == 0 && len(policy.RequiredForcedSubtitleLanguages) == 0 {
		addReview("Aucun critère de langue audio ou de sous-titres forcés n'est configuré.")
		return result
	}

	audioTracks := tracksOfType(metadata.Tracks, 2)
	for _, rawWanted := range policy.RequiredAudioLanguages {
		wanted := canonicalLanguage(rawWanted)
		if wanted == "" {
			addReview("Une langue audio obligatoire configurée est invalide.")
			continue
		}
		found := false
		unknown := false
		for _, track := range audioTracks {
			lang := trackLanguage(track)
			if lang == "" {
				unknown = true
				continue
			}
			if lang == wanted {
				found = true
			}
		}
		if !found {
			if unknown || len(audioTracks) == 0 {
				addReview(fmt.Sprintf("Impossible de confirmer la présence d'une piste audio en %s.", wanted))
			} else {
				addReject(fmt.Sprintf("Aucune piste audio en %s n'est présente.", wanted))
			}
		}
	}

	subtitleTracks := tracksOfType(metadata.Tracks, 17)
	for _, rawWanted := range policy.RequiredForcedSubtitleLanguages {
		wanted := canonicalLanguage(rawWanted)
		if wanted == "" {
			addReview("Une langue de sous-titres forcés obligatoire configurée est invalide.")
			continue
		}
		foundForced := false
		unknown := false
		for _, track := range subtitleTracks {
			lang := trackLanguage(track)
			if lang == "" {
				unknown = true
				continue
			}
			if lang != wanted {
				continue
			}
			if !track.ForcedKnown {
				unknown = true
				continue
			}
			if track.Forced {
				foundForced = true
			}
		}
		if !foundForced {
			if unknown {
				addReview(fmt.Sprintf("Le caractère forcé des sous-titres en %s ne peut pas être confirmé.", wanted))
			} else {
				addReject(fmt.Sprintf("Aucune piste de sous-titres explicitement forcée en %s n'est présente.", wanted))
			}
		}
	}

	if result.Status == decisionPass {
		result.Reasons = append(result.Reasons, "Toutes les exigences configurées sont satisfaites par les métadonnées détectées.")
	}
	sort.Strings(result.Reasons)
	return result
}

func tracksOfType(tracks []mediaTrackMetadata, kind uint64) []mediaTrackMetadata {
	var out []mediaTrackMetadata
	for _, track := range tracks {
		if track.Type == kind {
			out = append(out, track)
		}
	}
	return out
}

func trackLanguage(track mediaTrackMetadata) string {
	if lang := canonicalLanguage(track.LanguageIETF); lang != "" {
		return lang
	}
	return canonicalLanguage(track.Language)
}


// Decision actions are disabled by default until the operator explicitly
// switches the plugin to enforce mode.
func decisionModeFromEnvironment() string {
	if strings.EqualFold(strings.TrimSpace(os.Getenv("HOLYARRS_PLUGIN_SETTING_DECISION_MODE")), "enforce") {
		return "enforce"
	}
	return "observe"
}

func hasMissingRequiredForcedSubtitle(result decisionResult) bool {
	for _, reason := range result.Reasons {
		if strings.HasPrefix(reason, "Aucune piste de sous-titres explicitement forcée en ") {
			return true
		}
	}
	return false
}

func hasMissingRequiredAudio(result decisionResult) bool {
	for _, reason := range result.Reasons {
		if strings.HasPrefix(reason, "Aucune piste audio en ") {
			return true
		}
	}
	return false
}
