# Feuille de route — Forced Detect

Cette feuille de route est la référence du développement. Les lots sont réalisés dans l'ordre. Une étape n'est déclarée terminée qu'après vérification du code et des tests correspondants.

## Objectif

Contrôler une release pendant son téléchargement dans qBittorrent afin de déterminer le plus tôt possible si elle contient les pistes audio et les sous-titres attendus, notamment les sous-titres français forcés.

## Principes non négociables

- Compatible avec les trackers sans intégration spécifique à un tracker.
- Plugin HolyArrs autonome en Go pur, sans cgo et sans téléchargement de binaire à l'exécution.
- Lecture seule des volumes de téléchargement.
- Autorisations HolyArrs minimales, explicites et compréhensibles.
- Aucun rejet automatique sur une analyse incomplète ou incertaine : utiliser REVIEW.
- Ne jamais afficher ni journaliser les identifiants qBittorrent.
- Les événements HolyArrs sont complétés par une réconciliation périodique pour compenser les événements manqués.
- Respecter les règles de partage/seeding et les protections du client torrent.

## Lots

### Lot 0 — Socle du dépôt
- [x] Créer la branche `feature/forced-detect`.
- [x] Ajouter le module Go du plugin.
- [x] Ajouter le manifeste HolyArrs et l'icône.
- [x] Prévoir jusqu'à dix volumes autorisés en lecture seule.
- [x] Ajouter les réglages qBittorrent avec mot de passe de type secret.
- [x] Vérifier gofmt, go vet, go test et les compilations Linux amd64, arm64 et arm/v7 sur le socle initial.
- [x] Supprimer l'adresse e-mail fictive du manifeste ; conserver l'URL GitHub Issues comme point de contact public valide.

### Lot 1 — Contrat HolyArrs
- [x] Déclarer les événements de cycle de vie des téléchargements dans le manifeste.
- [x] Lire le flux d'événements HolyArrs transmis sur l'entrée standard.
- [x] Persister le dernier identifiant d'événement traité et ignorer les doublons.
- [x] Reconnaître le signal indiquant que des événements ont été manqués.
- [x] Vérifier la structure utile de `download.grab` : les données de média identifient le titre, tandis que les épisodes peuvent fournir les identifiants de Slots.
- [x] Vérifier les variables d’environnement officielles `HOLYARRS_PLUGIN_TARGET` et `HOLYARRS_PLUGIN_TOKEN` (adresse locale et jeton Bearer renouvelé à chaque démarrage).
- [x] Implémenter le socle du client HTTP HolyArrs avec authentification Bearer, délai maximal et limite de taille de réponse.
- [x] Décoder la réponse de `/api/v1/downloads/view` et lire les lignes de téléchargements actives.
- [x] Corréler `download.grab` à une ligne active par titre et, pour les séries, par identifiants de Slots ; refuser les correspondances multiples (tests CI réussis).
- [x] Ajouter une première réconciliation périodique de la liste des téléchargements actifs et une file persistante de reprises `download.grab` (tests CI réussis ; reconstruction complète des événements perdus encore à faire).
- [x] Tester les cas de redémarrage et d'événements manqués : les événements `download.grab` en erreur temporaire sont conservés sur disque et réessayés périodiquement, même après checkpoint ; le signal HolyArrs `missed` déclenche une réconciliation durable de l'inventaire des torrents actifs et met en file les téléchargements sans inspection. L'inventaire est borné à 500 lignes utiles ; si cette limite est dépassée ou si l'API échoue, le marqueur reste actif et la réconciliation n'est pas déclarée terminée.

### Lot 2 — Connexion qBittorrent
- [x] Implémenter l'authentification Web API et la gestion de session/cookie (test simulé et CI réussis).
- [x] Lire la version de qBittorrent et retrouver un torrent par son empreinte (test simulé et CI réussis).
- [x] Lire `app/webapiVersion`, valider le niveau minimal API 2.0 avant de marquer la session qBittorrent comme connectée, et couvrir les versions valides, anciennes et malformées par tests CI réussis. Les capacités propres aux endpoints sont ensuite vérifiées à leur première utilisation ; aucune fonction non confirmée n'est supposée disponible.
- [x] Ajouter et valider les correspondances entre chemins qBittorrent et volumes autorisés (tests unitaires et CI réussis).
- [x] Lire les informations torrent et les fichiers (tailles, progression, priorités, disponibilité et plages de pièces) ainsi que l'état de chaque pièce (tests CI réussis).
- [x] Mettre en place une lecture cohérente des données qBittorrent pendant l'inspection : relecture de l'identité du torrent avant/après les endpoints fichiers, géométrie et pièces ; détection des déplacements/changements de disposition et des tableaux de pièces incomplets ; trois tentatives bornées avant de conserver le grab en attente. Les variations normales de progression ne provoquent pas de faux échec (tests CI réussis). La réconciliation qBittorrent s'exécute indépendamment de la disponibilité de HolyArrs. Elle vérifie les snapshots persistants, ne les conserve que si le torrent existe encore et ne les supprime qu'après confirmation de son absence ; une panne qBittorrent ou l'annulation du contexte laisse le snapshot intact. La vérification périodique dispose de son propre délai de 5 secondes et s'exécute même si l'API HolyArrs est indisponible (tests CI réussis : `go vet`, `go test -race`, builds Linux amd64, arm64 et arm/v7).
- [x] Ne jamais journaliser les secrets ni les cookies.

### Lot 3 — Accès partiel et stratégie de pièces
- [x] Ajouter les commandes qBittorrent pour lire, activer et restaurer les options de téléchargement, avec relecture de l'état pour vérifier le résultat. Les commandes de bascule ne sont jamais rejouées automatiquement après 401/403 ou réponse réseau ambiguë : la session est invalidée, puis la réconciliation relit l'état distant avant toute nouvelle bascule (tests CI réussis).
- [x] Lire l'état des pièces, la plage de pièces associée à chaque fichier et déterminer si un préfixe de pièces est entièrement téléchargé (tests CI réussis).
- [x] Lire la géométrie réelle du torrent (`piece_size`, `total_size`, `pieces_num`) et calculer une longueur de préfixe lisible de façon conservatrice, y compris les fichiers qui commencent au milieu d'une pièce (tests CI réussis).
- [x] Sauvegarder durablement les réglages qBittorrent initiaux avant modification et fournir leur restauration après analyse (tests CI réussis).
- [x] Confirmer la limite de l'API : pas de commande documentée pour imposer directement une priorité arbitraire à chaque pièce ; la stratégie d'inspection privilégie les premières/dernières pièces et évite de forcer le mode séquentiel.
- [x] Identifier les fichiers vidéo candidats et ignorer les échantillons, bandes-annonces, bonus et chemins dangereux ; sélectionner un fichier uniquement lorsqu'il est clairement dominant, sinon refuser de deviner (tests CI réussis).
- [x] Mesurer les plages de pièces nécessaires aux métadonnées et calculer les préfixes/suffixes lisibles sans inclure de pièce incomplète (tests CI réussis).
- [x] Tester les options qBittorrent sur un client simulé, y compris la conservation d'un mode séquentiel déjà activé par l'utilisateur.
- [x] Déterminer précisément ce que qBittorrent permet ou non de prioriser par pièce.
- [x] Ne pas promettre une sélection arbitraire de pièces si l'API ne l'expose pas.
- [x] Sauvegarder les réglages initiaux, activer temporairement uniquement la priorité première/dernière pièce, puis restaurer l'état initial après inspection, interruption, redémarrage ou arrêt (tests CI réussis). Le mode séquentiel de l'utilisateur n'est jamais forcé ni désactivé.
- [x] Distinguer un torrent réellement supprimé d'une panne temporaire de l'API qBittorrent lors de la restauration : nettoyer uniquement le snapshot devenu inutile après confirmation d'absence, conserver le snapshot en cas d'erreur transitoire (tests simulés et CI réussis : `go vet`, `go test -race`, builds Linux amd64, arm64 et arm/v7).
- [x] Écarter le téléchargement séquentiel forcé : la documentation et les échanges du projet qBittorrent le décrivent comme nuisible à la santé de l'essaim ; privilégier la priorité première/dernière pièce, généralement considérée comme adaptée à cet usage.
- [ ] Mesurer sur un vrai torrent l'effet réel sur le ratio, le seeding et la disponibilité des pièces ; la CI simulée ne permet pas de conclure sur le comportement réel du réseau.

### Lot 4 — Analyse des fichiers incomplets
- [x] Détecter la disponibilité réelle des octets avant toute lecture et borner les lectures aux seuls octets garantis par les pièces téléchargées (tests CI réussis).
- [x] Ajouter un lecteur de préfixe qui vérifie le volume autorisé, les chemins relatifs, les liens symboliques et la taille réelle du fichier avant lecture (tests CI réussis).
- [x] Ajouter un parseur EBML/Matroska borné qui sait extraire les pistes audio, sous-titres et vidéo, leurs langues, codecs, drapeaux forcé/par défaut, dimensions, audio et premières informations HDR ; gérer les préfixes incomplets (tests CI réussis).
- [x] Analyser les métadonnées MP4 et les boîtes `moov` situées en fin de fichier : extraction depuis préfixe/suffixe vérifiés, tailles de boîtes standard/étendues/à taille zéro, en-têtes `mvhd` version 0/1 et tests de troncature (CI réussie).
- [x] Ajouter un parseur ISO BMFF/MP4 capable de trouver `moov` dans un préfixe ou un suffixe vérifié, y compris lorsque `moov` est placé en fin de fichier (tests CI réussis).
- [x] Extraire les pistes audio, vidéo et sous-titres Matroska/MP4, les langues, codecs, drapeaux forced lorsqu'ils sont explicitement signalés, dimensions, canaux audio, informations couleur HDR et indicateurs Dolby Vision pris en charge (tests CI réussis ; les cas non documentés restent inconnus plutôt que supposés).
- [x] Distinguer « piste absente » (liste de pistes complète) de « métadonnées pas encore disponibles » (préfixe incomplet et reprise ultérieure).
- [x] Ajouter des tests avec échantillons EBML synthétiques et préfixes tronqués (tests CI réussis).
- [x] Renforcer les non-régressions des parseurs : boîtes MP4 à taille étendue 64 bits et taille zéro, `mvhd` version 1, tables `stsd` vides ou malformées ; pistes Matroska sans type/codec, éléments à taille inconnue et flottants NaN/Inf/négatifs rejetés. Les métadonnées structurellement incomplètes restent en attente/REVIEW au lieu d'être interprétées comme une piste valide (tests et `go vet` CI réussis ; matrice de compilation en cours).
- [ ] Ajouter des fichiers de référence réels et des tests de non-régression MP4.

- [x] Brancher la sélection, la lecture partielle et les parseurs sur `download.grab` ; conserver l'événement en attente tant que les octets vérifiés sont insuffisants.
- [x] Persister les résultats `metadata_ready` et `review_required` dans `inspections.json` et éviter les inspections concurrentes du même torrent (tests CI réussis).
- [x] Restaurer les réglages qBittorrent même après une interruption ou une session Web API expirée (tests CI réussis).

### Lot 5 — Moteur de décision
- [x] Définir les règles configurables d'attendus audio et sous-titres via les réglages de langues obligatoires (codes ISO 639-1/639-2 usuels, séparés par des virgules).
- [x] Implémenter le moteur déterministe PASS, REJECT et REVIEW avec explications persistées.
- [x] Normaliser les langues (fra/fr, eng/en, fr-FR/fr, etc.) avant comparaison.
- [x] REJECT uniquement lorsqu'une exigence configurée est explicitement absente ; toute langue ou propriété incertaine fait passer la décision en REVIEW.
- [x] Ajouter l'action HolyArrs de refus avec suppression du téléchargement et demande de recherche suivante ; vérifier l'état actif avant de rejouer une action après interruption.
- [x] Persister l'état de l'action et éviter les doubles appels après succès enregistré (tests simulés).
- [x] PASS : les réglages qBittorrent sont restaurés et HolyArrs poursuit son flux normal sans action destructive.
- [x] REVIEW : mettre en pause le téléchargement via l'API HolyArrs, sans toucher à un téléchargement déjà en pause et sans reprise automatique ; conserver les raisons et l'état de pause.
- [x] Ajouter la validation humaine et la reprise explicite après examen : bouton visible uniquement pour un REVIEW mis en pause par Forced Detect, appel de `POST /api/v1/downloads/{id}/resume` via le pont sécurisé HolyArrs, retour d'état et enregistrement `resumed_manually` après confirmation par la vue HolyArrs (tests unitaires et CI réussis : `go vet`, `go test -race`, builds Linux amd64, arm64 et arm/v7). Les téléchargements déjà en pause avant le plugin ne sont pas repris.
- [x] Tester le cycle des actions PASS/REJECT/REVIEW sur API HolyArrs simulée, la persistance puis le rechargement après redémarrage, l'absence de doublon et l'absence d'action distante en mode observe (CI réussie). Le refus REJECT est également retesté après succès distant mais avant checkpoint local : la vérification de la liste active empêche un second POST. Pour REVIEW, un arrêt après la pause distante laisse volontairement l'état « déjà en pause » à la reprise : le plugin ne revendique pas une pause dont il ne peut plus prouver l'origine et ne propose donc pas de reprise manuelle potentiellement dangereuse.
- [x] Étendre les tests de bout en bout du flux `download.grab` → API HolyArrs → qBittorrent → sélection/lecture partielle → analyse → décision : les scénarios PASS (Matroska), REJECT (exigence audio explicitement absente) et REVIEW (sélection vidéo ambiguë) traversent le vrai lecteur stdin et les stores persistants. Les scénarios REJECT/REVIEW vérifient la restauration des réglages qBittorrent, le checkpoint et le nettoyage de la file. Ils commencent désormais par une panne qBittorrent HTTP 503 : le grab est conservé malgré l'avancement du checkpoint, puis après redémarrage les stores et clients HTTP sont recréés et la file indépendante est drainée dès le retour du service. Le rejeu ultérieur ne répète aucune action distante (CI réussie : tests, `go vet`, builds Linux amd64, arm64 et arm/v7). Cas déjà couverts : les métadonnées extraites sont persistées dans l'état `metadata_extracted` avant l'évaluation et la décision reprend après redémarrage sans relire le média ; un `download.grab` en erreur temporaire est conservé dans `pending-grabs.json`, même si son identifiant est checkpointé, puis repris après redémarrage par la réconciliation périodique (test via le lecteur réel d'événements). Les tests qBittorrent couvrent également la réauthentification différée après 401/403 sans rejouer une commande de bascule, la réponse perdue après application effective d'une bascule (restauration à partir de l'état distant), ainsi que la conservation du snapshot après une restauration partielle en erreur réseau et sa reprise idempotente. Un test du lecteur réel d'événements vérifie qu'une panne qBittorrent 503 conserve le grab dans la file et ne crée ni inspection ni décision. Le scénario d'intégration `download.grab` → lecture partielle → analyse Matroska a également été étendu pour passer par le véritable lecteur d'événements et la file persistante : le premier passage conserve le grab et avance le checkpoint lorsque les pièces sont insuffisantes ; après redémarrage simulé, les stores et clients HTTP sont recréés, la file est drainée dès que les octets sont disponibles, les métadonnées et la décision sont persistées, les réglages qBittorrent sont restaurés et l'événement est retiré de la file. Un second scénario de redémarrage couvre désormais le point précis après persistance de `metadata_extracted` mais avant restauration des options qBittorrent et écriture de la décision : au redémarrage, le plugin restaure les réglages sauvegardés, réévalue les métadonnées persistées sans relire le média, puis enregistre PASS. Un autre test simule l'échec d'écriture du checkpoint après traitement et nettoyage réussi du grab ; si HolyArrs rejoue l'événement au redémarrage, le dossier d'inspection rechargé évite toute nouvelle analyse et toute action distante. Les autres frontières du pipeline restent à couvrir. Des tests supplémentaires couvrent maintenant la perte de réponse après pause REVIEW (le redémarrage ne revendique pas la pause et ne propose pas de reprise), la reprise du vrai gestionnaire `download.grab` depuis un enregistrement `metadata_ready` avec action en attente après redémarrage, ainsi que le succès distant d'un REJECT suivi d'un échec d'écriture du checkpoint local : la réconciliation vérifie l'état HolyArrs et ne rejoue pas le POST. La restauration qBittorrent après redémarrage est également testée après une bascule appliquée dont la réponse a été perdue : le snapshot durable est rechargé, l'état distant est relu et le réglage initial restauré sans double bascule. La file `pending-grabs.json` conserve désormais en mémoire un événement si l'écriture de sa suppression échoue ; un test de bout en bout vérifie aussi qu'un REJECT déjà appliqué n'est pas répété lorsque le nettoyage de la file échoue. Enfin, la récupération d'un inventaire `missed` partiellement valide est testée : les événements déjà mis en file ne sont pas dupliqués lors de la reprise, et le marqueur reste présent tant que toutes les lignes actives n'ont pas été vérifiées. La préparation qBittorrent est aussi couverte lorsque l'écriture du snapshot initial échoue : aucune option distante ne doit être modifiée sans sauvegarde durable. Enfin, si la restauration distante est déjà correcte mais que la suppression du snapshot échoue localement, celui-ci reste conservé et peut être nettoyé lors d'une nouvelle tentative sans nouvelle bascule.
- [x] Tester la reprise après restauration qBittorrent ambiguë : le serveur applique la bascule de restauration puis renvoie une erreur réseau, le snapshot reste durable et les métadonnées restent à l'état `metadata_extracted`. Après rechargement des stores et recréation des clients, le plugin relit l'état distant déjà restauré, ne rejoue aucune bascule, supprime le snapshot après confirmation et reprend l'évaluation PASS (CI réussie : tests race, vet et builds Linux amd64/arm64/armv7).

### Lot 6 — Évaluation du besoin de sous-titres forcés
- [x] Récupérer depuis HolyArrs le titre, le type, l'année, le synopsis, la langue originale, les genres et la durée.
- [x] Définir et exécuter les règles déterministes audio/sous-titres avant toute analyse IA.
- [x] Ajouter une analyse IA OpenAI facultative via l'API Responses, avec clé secrète et modèle configurable.
- [x] Exiger un seuil de confiance configurable (0,80 par défaut) ; toute réponse incertaine, invalide ou en erreur mène à REVIEW.
- [x] Ne transmettre que les métadonnées du titre et les langues/codecs/indicateurs des pistes ; aucun fichier vidéo, chemin local, nom de torrent ou identifiant qBittorrent n'est envoyé.
- [ ] Ajouter d'autres fournisseurs IA interchangeables et tester avec une vraie clé API sans déclencher d'action destructive.

### Lot 7 — Interface de configuration et observabilité
- [x] Documenter les dix emplacements de volumes, les variables injectées et les correspondances de chemins.
- [ ] Tester l'ajout d'hôtes qBittorrent dans les autorisations réseau HolyArrs sur une instance réelle.
- [x] Ajouter des diagnostics de configuration au démarrage et documenter les erreurs courantes d'accès aux dossiers, d'API et de connexion qBittorrent ; les essais réels des autorisations réseau restent à faire.
- [x] Conserver dans chaque dossier d’inspection l’historique des transitions de décision et d’action, sans identifiants qBittorrent ni secrets ; limiter à 100 transitions par torrent et éviter les doublons lors des reprises.
- [x] Ajouter un mode observation sans action distante (par défaut) et un mode enforcement explicite ; les décisions en attente sont rejouées au changement vers enforcement.
- [ ] Prévoir des réglages de seuils supplémentaires.

### Lot 8 — Validation et publication
- [x] Tests unitaires et tests simulés d'intégration HolyArrs/qBittorrent (CI réussie avec `go vet`, `go test -race` et validation JSON du manifeste) ; les essais contre les instances réelles restent à faire.
- [ ] Validation du manifeste avec les outils HolyArrs.
- [x] Compilation CGO_ENABLED=0 pour linux/amd64, linux/arm64 et linux/arm/v7 (CI réussie).
- [x] Rédiger un plan détaillé de validation réelle HolyArrs/qBittorrent, incluant permissions, mode observe, scénarios PASS/REVIEW/REJECT, interruptions et compte rendu (`INTEGRATION_TEST_PLAN.md`).
- [ ] Essais en environnement de test avec torrents légaux et fichiers de test.
- [ ] Vérifier pause, reprise, refus, recherche suivante et règles de seeding.
- [ ] Rédiger la documentation d'installation et de dépannage.
- [ ] Créer une version taguée et préparer la soumission au catalogue HolyArrs.

## État actuel

Une page de suivi en lecture seule est maintenant déclarée dans le menu Plugins HolyArrs et génère son contenu à la demande depuis les inspections persistées. Les alertes HolyArrs sont maintenant envoyées pour les décisions REVIEW/REJECT et leur état d’envoi est persisté. Les diagnostics au démarrage vérifient la configuration HolyArrs, les droits du dossier de données, les volumes autorisés, les correspondances de chemins et les paramètres qBittorrent sans exposer de chemins ni de secrets ; une vérification distante de l’API HolyArrs et de l’authentification/version qBittorrent est également exécutée. Le socle, le client HTTP HolyArrs, la corrélation prudente des événements `download.grab` et le client qBittorrent sont implémentés. À la réception d'un grab, le plugin retrouve le torrent, sélectionne un fichier vidéo non ambigu, active temporairement uniquement la priorité première/dernière pièce (sans forcer le mode séquentiel), puis attend que des octets contigus soient réellement disponibles. Il lit uniquement les plages vérifiées dans les volumes autorisés et analyse les conteneurs Matroska/EBML ou MP4, y compris un `moov` placé en fin de fichier. Les métadonnées extraites sont persistées dans `inspections.json`. Les réglages qBittorrent initiaux sont sauvegardés dans `torrent-options.json` et restaurés après inspection, après interruption, au redémarrage ou à l'arrêt ; la session Web API est renouvelée en cas de réponse 401/403. Les événements incomplets restent dans la file persistante et sont réessayés. Les cas sans fichier vidéo clair ou avec métadonnées non prises en charge sont enregistrés en `review_required`. La CI valide `go vet`, `go test -race` et les builds Linux amd64, arm64 et arm/v7. Le moteur déterministe PASS/REJECT/REVIEW est maintenant branché aux métadonnées et aux critères configurés. PASS laisse HolyArrs poursuivre normalement après restauration des réglages qBittorrent ; REJECT demande à HolyArrs de refuser la release et de rechercher un remplacement ; REVIEW est enregistré et expliqué, puis le téléchargement est mis en pause via HolyArrs (sauf s'il était déjà en pause). Le plugin ne le reprend jamais automatiquement ; la page de suivi propose maintenant une action explicite de validation/reprise pour les téléchargements qu'il a lui-même mis en pause. L'action passe par le pont sécurisé de HolyArrs et respecte les permissions `downloads.control` ainsi que les droits de l'utilisateur connecté. Les téléchargements déjà en pause avant Forced Detect restent sans action de reprise. Les essais sur instance réelle et les tests de bout en bout restent à faire ; la page de suivi et les alertes sont disponibles. L'évaluation contextuelle du besoin de sous-titres forcés est maintenant facultativement assistée par OpenAI : le plugin récupère le contexte du titre dans HolyArrs, transmet uniquement les métadonnées utiles à l'API Responses sans stocker la réponse côté API, puis applique un seuil de confiance configurable. Une erreur ou une confiance insuffisante mène à REVIEW. D'autres fournisseurs IA et les essais avec une vraie clé API et des instances réelles restent à faire. Aucun usage en production.
