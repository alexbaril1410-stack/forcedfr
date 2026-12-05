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
- [ ] Remplacer l'adresse de support provisoire avant publication.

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
- [ ] Tester les cas de redémarrage et d'événements manqués ; les événements `download.grab` en erreur temporaire sont maintenant conservés sur disque et réessayés périodiquement.

### Lot 2 — Connexion qBittorrent
- [x] Implémenter l'authentification Web API et la gestion de session/cookie (test simulé et CI réussis).
- [x] Lire la version de qBittorrent et retrouver un torrent par son empreinte (test simulé et CI réussis).
- [ ] Vérifier les capacités disponibles selon la version installée et lire la version de l'API Web.
- [x] Ajouter et valider les correspondances entre chemins qBittorrent et volumes autorisés (tests unitaires et CI réussis).
- [x] Lire les informations torrent et les fichiers (tailles, progression, priorités, disponibilité et plages de pièces) ainsi que l'état de chaque pièce (tests CI réussis).
- [ ] Mettre en place une réconciliation tolérante aux changements d'état.
- [x] Ne jamais journaliser les secrets ni les cookies.

### Lot 3 — Accès partiel et stratégie de pièces
- [x] Ajouter les commandes qBittorrent idempotentes pour activer/désactiver le téléchargement séquentiel et la priorité première/dernière pièce, avec relecture de l'état pour vérifier le résultat (tests CI réussis).
- [x] Lire l'état des pièces, la plage de pièces associée à chaque fichier et déterminer si un préfixe de pièces est entièrement téléchargé (tests CI réussis).
- [x] Lire la géométrie réelle du torrent (`piece_size`, `total_size`, `pieces_num`) et calculer une longueur de préfixe lisible de façon conservatrice, y compris les fichiers qui commencent au milieu d'une pièce (tests CI réussis).
- [x] Sauvegarder durablement les réglages qBittorrent initiaux avant modification et fournir leur restauration après analyse (tests CI réussis).
- [x] Confirmer la limite de l'API : pas de commande documentée pour imposer directement une priorité arbitraire à chaque pièce ; stratégie fondée sur séquentiel, première/dernière pièce et priorité de fichier.
- [x] Identifier les fichiers vidéo candidats et ignorer les échantillons, bandes-annonces, bonus et chemins dangereux ; sélectionner un fichier uniquement lorsqu'il est clairement dominant, sinon refuser de deviner (tests CI réussis).
- [ ] Mesurer les plages de pièces nécessaires aux métadonnées.
- [ ] Tester le téléchargement séquentiel et la priorité première/dernière pièce.
- [ ] Déterminer précisément ce que qBittorrent permet ou non de prioriser par pièce.
- [ ] Ne pas promettre une sélection arbitraire de pièces si l'API ne l'expose pas.
- [ ] Prévoir une stratégie de repli sûre et restaurer les priorités normales après inspection.
- [ ] Vérifier que la méthode ne pénalise pas le ratio ni le seeding.

### Lot 4 — Analyse des fichiers incomplets
- [x] Détecter la disponibilité réelle des octets avant toute lecture et borner les lectures aux seuls octets garantis par les pièces téléchargées (tests CI réussis).
- [x] Ajouter un lecteur de préfixe qui vérifie le volume autorisé, les chemins relatifs, les liens symboliques et la taille réelle du fichier avant lecture (tests CI réussis).
- [x] Ajouter un parseur EBML/Matroska borné qui sait extraire les pistes audio, sous-titres et vidéo, leurs langues, codecs, drapeaux forcé/par défaut, dimensions, audio et premières informations HDR ; gérer les préfixes incomplets (tests CI réussis).
- [ ] Analyser les métadonnées MP4 et les boîtes `moov` situées en fin de fichier.
- [x] Ajouter un parseur ISO BMFF/MP4 capable de trouver `moov` dans un préfixe ou un suffixe vérifié, y compris lorsque `moov` est placé en fin de fichier (tests CI réussis).
- [x] Extraire les pistes audio, vidéo et sous-titres Matroska/MP4, les langues, codecs, drapeaux forced lorsqu'ils sont explicitement signalés, dimensions, canaux audio, informations couleur HDR et indicateurs Dolby Vision pris en charge (tests CI réussis ; les cas non documentés restent inconnus plutôt que supposés).
- [ ] Distinguer « piste absente » de « métadonnées pas encore disponibles ».
- [x] Ajouter des tests avec échantillons EBML synthétiques et préfixes tronqués (tests CI réussis).
- [ ] Ajouter des fichiers de référence réels et des tests de non-régression MP4.

### Lot 5 — Moteur de décision
- [ ] Définir les règles configurables d'attendus audio et sous-titres.
- [ ] Implémenter PASS, REJECT et REVIEW.
- [ ] PASS : restaurer les priorités et laisser HolyArrs terminer le téléchargement normalement.
- [ ] REJECT : utiliser l'API HolyArrs de refus/recherche suivante avec les paramètres vérifiés.
- [ ] REVIEW : conserver le téléchargement en attente et expliquer les raisons.
- [ ] Rendre les décisions idempotentes pour éviter les doubles actions.

### Lot 6 — Évaluation du besoin de sous-titres forcés
- [ ] Récupérer les métadonnées utiles du média depuis HolyArrs.
- [ ] Définir des règles déterministes avant l'IA.
- [ ] Ajouter une analyse IA facultative, avec fournisseur configurable et secrets sécurisés.
- [ ] Exiger une confiance minimale et envoyer les cas ambigus vers REVIEW.
- [ ] Ne transmettre que les informations nécessaires au fournisseur IA.

### Lot 7 — Interface de configuration et observabilité
- [ ] Documenter les dix emplacements de volumes et leurs correspondances.
- [ ] Tester l'ajout d'hôtes qBittorrent dans les autorisations réseau HolyArrs.
- [ ] Expliquer les erreurs de connexion et d'accès aux dossiers.
- [ ] Journaliser les décisions, raisons et étapes sans données sensibles.
- [ ] Prévoir des réglages de seuils et un mode observation sans action destructive.

### Lot 8 — Validation et publication
- [x] Tests unitaires et tests simulés d'intégration HolyArrs/qBittorrent (CI réussie avec `go vet`, `go test -race` et validation JSON du manifeste) ; les essais contre les instances réelles restent à faire.
- [ ] Validation du manifeste avec les outils HolyArrs.
- [x] Compilation CGO_ENABLED=0 pour linux/amd64, linux/arm64 et linux/arm/v7 (CI réussie).
- [ ] Essais en environnement de test avec torrents légaux et fichiers de test.
- [ ] Vérifier pause, reprise, refus, recherche suivante et règles de seeding.
- [ ] Rédiger la documentation d'installation et de dépannage.
- [ ] Créer une version taguée et préparer la soumission au catalogue HolyArrs.

## État actuel

Le socle, le client HTTP HolyArrs, la lecture des téléchargements, la corrélation prudente des événements `download.grab` et le client qBittorrent sont implémentés. Le plugin peut identifier un téléchargement HolyArrs, demander à qBittorrent le torrent correspondant par empreinte et récupérer les métadonnées de ses fichiers. La réconciliation périodique inventorie les téléchargements actifs et réessaie les événements `download.grab` conservés dans une file persistante ; la reconstruction complète après perte d'événements reste à terminer. Une première couche de correspondance des chemins qBittorrent vers les volumes autorisés est ajoutée et validée par les tests unitaires et la CI ; elle reste à confirmer dans l'environnement réel. Les builds Linux amd64, arm64 et arm/v7 passent en CI. Les réglages séquentiel et première/dernière pièce sont pilotables et leurs valeurs initiales sont sauvegardées/restaurables ; ils ne sont pas encore appliqués automatiquement. Une sélection prudente des fichiers vidéo est ajoutée et branchée à `download.grab` : formats vidéo reconnus, exclusion des échantillons/bonus/bandes-annonces et refus des torrents multi-vidéos ambigus. Le client qBittorrent lit aussi la géométrie réelle des pièces ; un calcul conservateur détermine combien d'octets contigus peuvent être lus sans toucher à une pièce incomplète. Un lecteur sécurisé vérifie les chemins, les liens symboliques et la taille réelle avant lecture. Les parseurs EBML/Matroska et ISO BMFF/MP4 extraient les métadonnées des pistes audio, sous-titres et vidéo, y compris langues, codecs, drapeaux forced quand ils sont explicitement présents, dimensions, canaux audio, informations couleur HDR et indicateurs Dolby Vision pris en charge. Le parseur MP4 sait chercher `moov` au début ou à la fin du fichier. Les lecteurs de préfixe/suffixe ne lisent que les octets garantis par l'état des pièces. Ces briques sont couvertes par des tests synthétiques et la CI ; elles ne sont pas encore reliées au traitement des événements `download.grab`, à un moteur de décision ni utilisées pour modifier les réglages torrent. L'API qBittorrent expose l'état des pièces et les priorités de fichiers, mais pas une commande de priorité arbitraire par pièce. Aucun fichier partiel n'est encore analysé. Les tests d'intégration réels avec une instance HolyArrs et qBittorrent restent à effectuer. Aucun usage en production.
