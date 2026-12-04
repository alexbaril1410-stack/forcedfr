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
- [ ] Remplacer l'adresse de support provisoire avant publication.
- [ ] Exécuter gofmt, go vet, go test et les compilations Linux ciblées.

### Lot 1 — Contrat HolyArrs
- [ ] Vérifier les variables d'environnement, le jeton et l'adresse API fournis au plugin.
- [ ] Implémenter le client HTTP HolyArrs avec authentification Bearer et délais d'attente.
- [ ] Implémenter la lecture des téléchargements et de leurs détails.
- [ ] Vérifier le format réel de l'événement de téléchargement et son mécanisme de long-poll.
- [ ] Ajouter la réconciliation périodique et la persistance des identifiants déjà traités.
- [ ] Tester les cas de redémarrage et d'événements manqués.

### Lot 2 — Connexion qBittorrent
- [ ] Implémenter l'authentification Web API et la gestion de session/cookie.
- [ ] Vérifier la connexion, la version de qBittorrent et les capacités disponibles.
- [ ] Faire correspondre les chemins qBittorrent aux volumes autorisés visibles par le plugin.
- [ ] Lire les informations torrent, fichiers, tailles, progression et état.
- [ ] Mettre en place une réconciliation tolérante aux changements d'état.
- [ ] Ne jamais journaliser les secrets ni les cookies.

### Lot 3 — Accès partiel et stratégie de pièces
- [ ] Identifier le fichier vidéo principal et ignorer les fichiers non pertinents.
- [ ] Mesurer les plages de pièces nécessaires aux métadonnées.
- [ ] Tester le téléchargement séquentiel et la priorité première/dernière pièce.
- [ ] Déterminer précisément ce que qBittorrent permet ou non de prioriser par pièce.
- [ ] Ne pas promettre une sélection arbitraire de pièces si l'API ne l'expose pas.
- [ ] Prévoir une stratégie de repli sûre et restaurer les priorités normales après inspection.
- [ ] Vérifier que la méthode ne pénalise pas le ratio ni le seeding.

### Lot 4 — Analyse des fichiers incomplets
- [ ] Détecter la disponibilité réelle des octets avant toute lecture.
- [ ] Analyser les métadonnées Matroska/EBML.
- [ ] Étudier le support MP4 et les métadonnées situées en fin de fichier.
- [ ] Extraire les pistes audio et sous-titres, langues, codecs, drapeaux forced/default, résolution, HDR/Dolby Vision et conteneur.
- [ ] Distinguer « piste absente » de « métadonnées pas encore disponibles ».
- [ ] Ajouter des tests avec fichiers complets, tronqués et échantillons synthétiques.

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
- [ ] Tests unitaires et tests d'intégration.
- [ ] Validation du manifeste avec les outils HolyArrs.
- [ ] Compilation CGO_ENABLED=0 pour linux/amd64, linux/arm64 et linux/arm/v7.
- [ ] Essais en environnement de test avec torrents légaux et fichiers de test.
- [ ] Vérifier pause, reprise, refus, recherche suivante et règles de seeding.
- [ ] Rédiger la documentation d'installation et de dépannage.
- [ ] Créer une version taguée et préparer la soumission au catalogue HolyArrs.

## État actuel

Le lot 0 est amorcé. Le code présent est un squelette de démarrage et de lecture des paramètres : il ne surveille pas encore HolyArrs et ne pilote pas encore qBittorrent. Aucun usage en production avant validation des lots d'intégration et de sécurité.
