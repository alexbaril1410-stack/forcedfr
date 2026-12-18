# Feuille de route Forced Detect

## Périmètre fonctionnel

Forced Detect vérifie uniquement les sous-titres forcés. Les pistes audio, leurs langues et leurs codecs ne participent ni aux décisions ni à l'analyse IA.

## État du développement

- [x] Identification des téléchargements par `payload.data.download_id` (HolyArrs 1.4.0+).
- [x] Client API HolyArrs pour les détails, les fichiers et l'ordre des pièces.
- [x] Suppression du client HTTP qBittorrent, des identifiants, des correspondances de chemins et des réglages associés.
- [x] Lecture des fichiers partiels exclusivement dans les dossiers autorisés par HolyArrs.
- [x] Confinement des chemins et contrôle des liens symboliques.
- [x] Demande de priorité première/dernière pièce via HolyArrs, avec sauvegarde et restauration de l'état initial.
- [x] Repli en attente de fin de fichier lorsque le téléchargeur ne prend pas en charge `piece-order` (HTTP 409).
- [x] Analyse Matroska/EBML et MP4 limitée aux métadonnées nécessaires.
- [x] Décision déterministe PASS/REJECT/REVIEW limitée aux sous-titres forcés.
- [x] Analyse contextuelle facultative Brave Search + Groq, avec cache et seuil de confiance.
- [x] File d'événements persistante, reprise après redémarrage, historique et notifications.
- [ ] Valider les réponses API exactes sur une instance HolyArrs 1.4.0 réelle et chaque type de téléchargeur.
- [ ] Tester le cycle première/dernière pièce et la restauration après arrêt brutal.
- [ ] Tester les cas MP4 avec `moov` en fin de fichier et les fichiers Matroska dont les métadonnées arrivent en plusieurs pièces.
- [ ] Effectuer les scénarios PASS/REJECT/REVIEW en mode `observe`, puis dans un environnement isolé en mode `enforce`.
- [ ] Confirmer que le rejet, la recherche suivante, la pause et la reprise sont bien gérés par HolyArrs.
- [ ] Valider les permissions et le manifeste avec les outils de validation HolyArrs.

## Architecture cible

- HolyArrs choisit la release, la télécharge, applique son scoring et décide des recherches de remplacement.
- Forced Detect reçoit l'identifiant natif du téléchargement, inspecte les métadonnées de sous-titres et renvoie une décision.
- Toutes les opérations de téléchargement passent par l'API HolyArrs. Aucun client torrent n'est contacté directement.
- Les dossiers médias sont accessibles en lecture seule et restent confinés aux chemins autorisés.
- Les informations incomplètes ou ambiguës conduisent à une nouvelle tentative ou à REVIEW, jamais à un rejet prématuré.

## Publication

Aucune version n'est considérée comme prête pour la production tant que les tests d'intégration réels et la validation du manifeste ne sont pas terminés.
