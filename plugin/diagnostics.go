package main

import (
	"fmt"
	"os"
	"path/filepath"
)

type configDiagnostic struct {
	Name    string
	OK      bool
	Message string
}

// diagnoseConfiguration checks local configuration without exposing paths,
// credentials or host values in its output.
func diagnoseConfiguration(cfg config) []configDiagnostic {
	results := make([]configDiagnostic, 0, len(cfg.downloadDirs)+4)
	add := func(name string, ok bool, message string) {
		results = append(results, configDiagnostic{Name: name, OK: ok, Message: message})
	}

	if cfg.holyArrsTarget == "" || cfg.holyArrsToken == "" {
		add("HolyArrs", false, "adresse interne ou jeton manquant")
	} else if _, err := newHolyArrsClient(cfg.holyArrsTarget, cfg.holyArrsToken); err != nil {
		add("HolyArrs", false, "adresse de l'API invalide")
	} else {
		add("HolyArrs", true, "configuration locale présente ; connexion distante vérifiée lors de la réconciliation")
	}

	if cfg.dataDir == "" {
		add("Dossier de données", false, "variable HOLYARRS_PLUGIN_DATA absente")
	} else if err := checkWritableDirectory(cfg.dataDir); err != nil {
		add("Dossier de données", false, "dossier inaccessible ou non inscriptible")
	} else {
		add("Dossier de données", true, "lecture et écriture disponibles")
	}

	if len(cfg.downloadDirs) == 0 {
		add("Volumes de téléchargement", false, "aucun volume autorisé n'est monté")
	} else {
		for i, dir := range cfg.downloadDirs {
			name := fmt.Sprintf("Volume de téléchargement %d", i+1)
			info, err := os.Stat(dir)
			if err != nil || !info.IsDir() {
				add(name, false, "volume absent ou non accessible ; vérifier le montage en lecture seule dans HolyArrs")
				continue
			}
			handle, err := os.Open(dir)
			if err != nil {
				add(name, false, "volume détecté mais impossible à parcourir ; vérifier les droits de lecture")
				continue
			}
			_ = handle.Close()
			add(name, true, "dossier monté et parcourable")
		}
	}

	if cfg.pathResolverErr != nil {
		add("Correspondance des chemins", false, "format invalide ou destination hors des volumes autorisés")
	} else if cfg.pathResolver == nil {
		add("Correspondance des chemins", false, "résolveur de chemins indisponible")
	} else {
		add("Correspondance des chemins", true, "règles valides ; une correspondance identique n'est pas nécessaire si les chemins sont déjà communs")
	}

	if _, err := newQBittorrentClient(cfg.qBittorrentURL, cfg.username, cfg.password); err != nil {
		add("qBittorrent", false, "adresse Web API ou identifiants manquants/invalides")
	} else {
		add("qBittorrent", true, "adresse et identifiants présents ; connexion distante testée lors du premier accès")
	}
	return results
}

func checkWritableDirectory(path string) error {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("not a directory")
	}
	probe, err := os.CreateTemp(filepath.Clean(path), ".forced-detect-write-check-*")
	if err != nil {
		return err
	}
	name := probe.Name()
	if err := probe.Close(); err != nil {
		_ = os.Remove(name)
		return err
	}
	return os.Remove(name)
}
